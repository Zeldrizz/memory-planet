# Проверка из чистой копии. Одна архитектура для инструментов и провайдеров Terraform.
FROM python:3.12.16-slim-bookworm@sha256:44cf1793efa7c7a476bb0f2cff81443f4a072c90c1cb127e2924933daa3e8c64 AS base

FROM base AS tools
WORKDIR /downloads
ADD --checksum=sha256:c020da3e2b9e6ab1484119034bfe4233aa2b1669fc10e2455edded020ccd0510 https://releases.hashicorp.com/terraform/1.17.3/terraform_1.17.3_linux_amd64.zip terraform.zip
ADD --checksum=sha256:0403a88ae20913d11b10a2467b50087721fea7581736da6b9d3992f5357fe54b https://get.helm.sh/helm-v4.3.1-linux-amd64.tar.gz helm.tgz
ADD --checksum=sha256:a658dc3b11cfcf765f4c7511a4be6783330825d19c16c2d518cdba6d7d9575ad https://github.com/istio/istio/releases/download/1.32.1/istioctl-1.32.1-linux-amd64.tar.gz istio.tgz
ADD --checksum=sha256:e811827af26d822afb09a4f28314f61b618b12cff5369835a67f674d8b46f39a https://github.com/prometheus/prometheus/releases/download/v3.5.0/prometheus-3.5.0.linux-amd64.tar.gz prometheus.tgz
ADD --checksum=sha256:c31518ddd122663b3f3aa874cfe8178cb0988de944f29c74a0b9260920d115d3 https://github.com/yannh/kubeconform/releases/download/v0.7.0/kubeconform-linux-amd64.tar.gz kubeconform.tgz
ADD --checksum=sha256:63d2f666efd5456eff86c956449ecb322f2b6eb6c5a5af4714ebb318650867cd https://github.com/FiloSottile/age/releases/download/v1.4.0/age-v1.4.0-linux-amd64.tar.gz age.tgz
ADD --checksum=sha256:63d339f0da5ab53635a56f2490a7984dfe12dfcff22ad749f63edaf590168445 https://dl.google.com/go/go1.27.1.linux-amd64.tar.gz go.tgz
RUN mkdir /out && python -m zipfile -e terraform.zip /out && chmod +x /out/terraform \
    && tar -xzf helm.tgz -C /out --strip-components=1 linux-amd64/helm \
    && tar -xzf istio.tgz -C /out istioctl \
    && tar -xzf prometheus.tgz -C /out --strip-components=1 prometheus-3.5.0.linux-amd64/promtool \
    && tar -xzf kubeconform.tgz -C /out kubeconform \
    && tar -xzf age.tgz -C /out --strip-components=1 age/age age/age-keygen \
    && tar -xzf go.tgz -C /usr/local

FROM base
ENV PATH="/opt/venv/bin:/usr/local/go/bin:${PATH}" GOTOOLCHAIN=local GOMAXPROCS=2 CGO_ENABLED=0 \
    CHECKPOINT_DISABLE=1 PYTHONDONTWRITEBYTECODE=1 PIP_DISABLE_PIP_VERSION_CHECK=1
WORKDIR /project
COPY tools/platform/requirements.txt tools/platform/
RUN python -m venv /opt/venv && python -m pip install --no-cache-dir -r tools/platform/requirements.txt
COPY --from=tools /out/ /usr/local/bin/
COPY --from=tools /usr/local/go /usr/local/go
COPY go.work ./
COPY contracts/ contracts/
COPY pkg/ pkg/
COPY services/ services/
# Подготовка пакета заранее оставляет 90 секунд теста на саму проверку даже при эмуляции.
RUN go test -c -o /dev/null ./pkg/platform/shards
COPY . .
CMD ["bash", "scripts/verify-platform.sh"]
