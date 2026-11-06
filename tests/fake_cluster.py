"""Stateful REST test double, not a Kubernetes control plane or PromQL evaluator."""

import copy
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit


class FakeCluster:
    def __init__(self):
        self.desired=2
        self.rv=42
        self.cpu=.27
        self.psi=.4
        self.throttle=.3
        self.ready=None
        self.hpa=False
        self.extra_pods=[]
        self.missing_metric=False
        self.duplicate_metric=False
        self.prom_warning=False
        self.prom_status=200
        self.scale_conflict=False
        self.leases={}
        self.requests=[]
        self.scale_writes=[]
        self.allowed=True
        self.api_status=200
        self.pages=False
        cluster=self

        class Handler(BaseHTTPRequestHandler):
            def handle_request(self):
                url=urlsplit(self.path)
                query=parse_qs(url.query)
                size=int(self.headers.get("Content-Length",0))
                body=json.loads(self.rfile.read(size)) if size else None
                cluster.requests.append((self.command,url.path,query,body,self.headers.get("Authorization")))
                code,payload=cluster.dispatch(self.command,url.path,query,body)
                raw=json.dumps(payload).encode()
                self.send_response(code)
                self.send_header("Content-Type","application/json")
                self.send_header("Content-Length",str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)
            do_GET=handle_request
            do_POST=handle_request
            do_PUT=handle_request
            def log_message(self,*a): pass
        self.server=ThreadingHTTPServer(("127.0.0.1",0),Handler)
        self.thread=threading.Thread(target=self.server.serve_forever,daemon=True)
        self.url=f"http://127.0.0.1:{self.server.server_port}"

    def start(self): self.thread.start(); return self
    def close(self): self.server.shutdown(); self.server.server_close(); self.thread.join(2)

    def deployment(self):
        n=self.desired;ready=n if self.ready is None else self.ready
        return {"apiVersion":"apps/v1","kind":"Deployment",
                "metadata":{"name":"target-service-v1","namespace":"test-app","uid":"dep-1","resourceVersion":str(self.rv),"generation":1},
                "spec":{"replicas":n,"selector":{"matchLabels":{"app":"target-service","version":"v1"}},
                        "template":{"spec":{"containers":[{"name":"target-service"},{"name":"test-sidecar"}]}}},
                "status":{"replicas":n,"readyReplicas":ready,"availableReplicas":ready,"updatedReplicas":n,"observedGeneration":1}}

    def pod(self,i):
        ready=self.ready is None or i<self.ready
        return {"metadata":{"name":f"target-service-v1-p{i}","uid":f"pod-{i}","ownerReferences":[{"kind":"ReplicaSet","uid":"rs-1","controller":True}]},
                "spec":{"containers":[{"name":"target-service","resources":{"requests":{"cpu":"300m"},"limits":{"cpu":"300m"}}},
                                       {"name":"test-sidecar","resources":{"requests":{"cpu":"100m"}}}]},
                "status":{"phase":"Running","containerStatuses":[{"name":"target-service","containerID":f"containerd://app-{i}","state":{"running":{}},"ready":ready},
                                                                    {"name":"test-sidecar","containerID":f"containerd://proxy-{i}","state":{"running":{}},"ready":True}]}}

    def dispatch(self,method,path,query,body):
        if path=="/api/v1/query":
            if self.prom_status!=200: return self.prom_status,{}
            q=query['query'][0]
            value=self.cpu if "container_cpu_usage_seconds_total" in q else self.psi if "container_pressure_cpu_waiting_seconds_total" in q else self.throttle
            rows=[] if self.missing_metric else [{"metric":{"pod":f"target-service-v1-p{i}"},"value":[float(query['time'][0]),str(value)]} for i in range(self.desired)]
            if self.duplicate_metric and rows: rows.append(copy.deepcopy(rows[0]))
            response={"status":"success","data":{"resultType":"vector","result":rows}}
            if self.prom_warning: response['warnings']=['injected warning']
            return 200,response
        if self.api_status!=200: return self.api_status,{}
        if path.endswith("selfsubjectaccessreviews"):
            return 201,{"status":{"allowed":self.allowed}}
        if "/leases" in path:
            if method=="POST":
                name=body['metadata']['name']
                if name in self.leases: return 409,{}
                body=copy.deepcopy(body); body['metadata']['resourceVersion']='1';self.leases[name]=body
                return 201,body
            name=path.rsplit('/',1)[-1]
            old=self.leases.get(name)
            if old is None: return 404,{}
            if method=="GET": return 200,copy.deepcopy(old)
            if body['metadata']['resourceVersion']!=old['metadata']['resourceVersion']: return 409,{}
            body=copy.deepcopy(body);body['metadata']['resourceVersion']=str(int(old['metadata']['resourceVersion'])+1);self.leases[name]=body
            return 200,body
        if path.endswith('/scale'):
            if method=="PUT":
                if self.scale_conflict or body['metadata']['resourceVersion']!=str(self.rv): return 409,{}
                self.scale_writes.append(copy.deepcopy(body))
                self.desired=body['spec']['replicas'];self.rv+=1
            return 200,{"apiVersion":"autoscaling/v1","kind":"Scale","metadata":{"name":"target-service-v1","namespace":"test-app","uid":"dep-1","resourceVersion":str(self.rv)},"spec":{"replicas":self.desired}}
        if path.endswith('/deployments/target-service-v1'): return 200,self.deployment()
        if path.endswith('/replicasets'):
            return 200,{"items":[{"metadata":{"uid":"rs-1","ownerReferences":[{"kind":"Deployment","uid":"dep-1","controller":True}]}},
                                 {"metadata":{"uid":"foreign-rs","ownerReferences":[{"kind":"Deployment","uid":"foreign-dep","controller":True}]}}]}
        if path.endswith('/pods'):
            pods=[self.pod(i) for i in range(self.desired)]+self.extra_pods
            if self.pages and 'continue' not in query: return 200,{'metadata':{'continue':'page2'},'items':pods[:1]}
            if self.pages: pods=pods[1:]
            return 200,{'metadata':{},'items':pods}
        if path.endswith('/horizontalpodautoscalers'):
            return 200,{'items':[{'spec':{'scaleTargetRef':{'kind':'Deployment','name':'target-service-v1'}}}] if self.hpa else []}
        return 404,{}

