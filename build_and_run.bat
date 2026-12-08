docker network inspect job_network >NUL 2>&1 || docker network create job_network
docker rm -f rabbitmq jaeger grafana gateway vacancies cover_generator tests >NUL 2>&1

docker build -t cover_generator .\cover_generator
docker build -t gateway .\gateway
docker build -t vacancies .\vacancies
docker build -t tests .\tests

docker run -d --name rabbitmq --network job_network -p 5672:5672 -p 15672:15672 -e RABBITMQ_DEFAULT_USER=admin -e RABBITMQ_DEFAULT_PASS=strongpassword rabbitmq:4-management
docker run -d --name jaeger --network job_network -p 16686:16686 -p 4317:4317 -p 4318:4318 cr.jaegertracing.io/jaegertracing/jaeger:2.23.0 --set=receivers.otlp.protocols.grpc.endpoint=0.0.0.0:4317 --set=receivers.otlp.protocols.http.endpoint=0.0.0.0:4318
docker run -d --name grafana --network job_network -p 3000:3000 -v "%~dp0grafana\provisioning:/etc/grafana/provisioning:ro" -v grafana_data:/var/lib/grafana -e GF_SECURITY_ADMIN_USER=admin -e GF_SECURITY_ADMIN_PASSWORD=admin -e GF_USERS_ALLOW_SIGN_UP=false -e GF_AUTH_ANONYMOUS_ENABLED=false grafana/grafana:latest

docker exec rabbitmq rabbitmqctl add_user gateway gateway
docker exec rabbitmq rabbitmqctl add_user vacancies vacancies
docker exec rabbitmq rabbitmqctl add_user cover_generator cover_generator
docker exec rabbitmq rabbitmqctl add_user tests tests

docker exec rabbitmq rabbitmqctl set_permissions -p / gateway ".*" ".*" ".*"
docker exec rabbitmq rabbitmqctl set_permissions -p / vacancies ".*" ".*" ".*"
docker exec rabbitmq rabbitmqctl set_permissions -p / cover_generator ".*" ".*" ".*"
docker exec rabbitmq rabbitmqctl set_permissions -p / tests ".*" ".*" ".*"

docker run -d --name gateway --network job_network -p 8000:8000 -e OTEL_SERVICE_NAME=gateway -e OTEL_EXPORTER_OTLP_ENDPOINT=http://jaeger:4318 gateway
docker run -d --name vacancies --network job_network -e OTEL_SERVICE_NAME=vacancies -e OTEL_EXPORTER_OTLP_ENDPOINT=http://jaeger:4318 vacancies
docker run -d --name cover_generator --network job_network -e OTEL_SERVICE_NAME=cover-generator -e OTEL_EXPORTER_OTLP_ENDPOINT=http://jaeger:4318 cover_generator
docker run -d --name tests --network job_network tests