
VERSION=v0.7
REGISTRY=gitea.mckeownlab.diy/gitea

prometheus-docker:
	@ docker build -f Promdocker -t ${REGISTRY}/prometheus-proxy:${VERSION} .

pws-docker:
	@ docker build -f PWSdocker -t ${REGISTRY}/pws-publisher:${VERSION} .

push-pws: pws-docker
	docker push ${REGISTRY}/pws-publisher:${VERSION}

push-prometheus: prometheus-docker
	docker push ${REGISTRY}/prometheus-proxy:${VERSION}
