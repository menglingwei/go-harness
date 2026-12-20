# 具身训练数据工厂 · 独立参考方案 v1

[中文](README.md) | [English](README.en.md) · [调研与测试指南](research.md)

![MCAP alignment and accepted trajectories](alignment.png)

这是独立示例，不改变 Go Harness 首版、生产契约或权限。先跑离线示例，再读[设计与上线条件](design.zh-CN.md)。在仓库根执行第一组命令，此后留在示例目录。使用 Python 3.11。

## 1. 可重复实验

```sh
cd examples/embodied
python3.11 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements-tools.txt
sh demo.sh
python -m unittest -v
```

打开 `work/demo/run/manifest.json`，应有 4 条通过、1 条 stale_state、训练和验证各 40 帧。脚本要求新目录，可用 `sh demo.sh work/second`。验证重跑用 `python pipeline.py local work/demo/raw work/demo/run`。完整性冲突会失败。原始输入、程序或配置变化时使用新目录。合成轨迹为线性关系，最小二乘行为克隆只检验数据能否消费，不能说明策略效果。

## 2. Prefect 与 Argo 二选一

```sh
python -m pip install -r requirements-prefect.txt
PREFECT_SERVER_ANALYTICS_ENABLED=false python prefect_flow.py work/demo/raw work/prefect
cmp work/demo/run/manifest.json work/prefect/manifest.json
```

Prefect 示例使用 4 个线程和本地路径。使用未配置远端 API 的独立 Prefect 环境以启动临时服务。生产时通过 Work Pool 部署 Flow 并挂共享存储，GPU 工作独立部署。同一批作业只由一个调度器重试。

Argo 示例要求已安装 Workflow Controller 和 CRD，控制器监听目标命名空间，集群可拉取镜像。准备独立命名空间 embodied 和同名空间的 arm-data PVC。卷须支持多节点读写、POSIX 硬链接、UID/GID 10001 写入，不能用不支持硬链接的对象存储挂载代替。镜像构建平台须与节点一致。用实际仓库地址替换示例地址，推送后从仓库取 digest。

```sh
export REPO=registry.example.com/team/arm
docker build -t "$REPO:v1" .
docker push "$REPO:v1"
export IMAGE="$(docker inspect --format '{{index .RepoDigests 0}}' "$REPO:v1")"
sh render.sh
curl -fL https://raw.githubusercontent.com/argoproj/argo-workflows/v4.1.8/api/jsonschema/schema.json -o work/schema.json
python verify_argo.py work/schema.json
kubectl config current-context
kubectl -n embodied get pvc arm-data
kubectl apply -f work/argo/rbac.yaml
kubectl create -f work/argo/template.yaml
kubectl create --dry-run=server -f work/argo/workflow.yaml
kubectl create -f work/argo/workflow.yaml -o custom-columns=NAME:.metadata.name,UID:.metadata.uid
kubectl -n embodied get workflows -w
```

`verify_argo.py` 用占位摘要验证两种对象并在本机模拟各容器命令，不访问集群。另对实际清单执行服务端 dry-run。模板按内容命名，已安装的相同模板无需再次创建。每次 create Workflow 都创建新运行，响应丢失应先查询。用 `kubectl -n embodied describe workflow NAME` 定位失败。挂载卷的工作站从 `/data/runs/UID` 读取产物。模板不自动删除 PVC 或已发布数据。清理时仅删除本次 Workflow 和不再引用的模板。

真实输入放在卷的 `/data/sources/batch01`，执行 `DATASET=batch01 sh render.sh work/batch01` 后改用该目录的模板和 Workflow。demo 是保留名。其他命名空间和 PVC 用 NAMESPACE、CLAIM 指定。生产应由受信服务选择它们。

## 3. OSS、标注和 LeRobot

在挂载卷的工作站独立执行。OSS 适配器使用 oss2 2.19.1，要求 HTTPS OSS_ENDPOINT、OSS_BUCKET、OSS_ACCESS_KEY_ID、OSS_ACCESS_KEY_SECRET、OSS_SESSION_TOKEN 环境变量和短期权限。SOURCE_SHA 是可信来源提供的 source.json 文件 SHA-256，每条记录还要有对应 MCAP 的 sha256。目标为独立、支持禁止覆盖语义的桶前缀，按版本写入，最后提交 manifest。初次使用先在测试桶验证冲突行为。演示以单文件读入内存，只适合小批数据。

```sh
python storage.py fetch raw/batch01 /data/sources/batch01 --sha256 "$SOURCE_SHA"
python storage.py push curated/arm "/data/runs/$RUN_UID"
```

`python label.py work/demo/run arm-0 --model qwen-vl-plus` 默认离线。仅对已授权外发的样本，设置 DASHSCOPE_API_KEY，选支持图片和 JSON 的北京地域模型并显式追加 `--online` 才发送首、中、末三帧和任务文本。结果在 review 下，不修改训练标签。失败残留 pending 时先核实供应商回执与用量。跨运行去重、预算与审批属于生产网关。

在独立 Python 3.11 环境安装基础依赖和 LeRobot。以下为可选导出，使用图像特征，输出目录须全新，分别生成 train 与 val，禁止混合计算统计量。训练端只使用 train 的统计量。先用对应版本读回校验，再登记新产物。

```sh
python3.11 -m venv .venv-export
.venv-export/bin/python -m pip install -r requirements.txt lerobot==0.4.3
.venv-export/bin/python consume.py work/demo/run --lerobot work/lerobot
```

## 4. 验证范围

本次离线、Prefect 3.4.25、Argo v4.1.8 Schema 和本地容器参数模拟产生相同的版本摘要 `4768f56c60f1cf30c7ae2e715ec23842088f68c4868d842fc42b158e2e58a135`。6 个测试通过，OSS 用内存替身，模型超时用故障注入。初次离线验证未使用 Docker，后续 kind 实测见下节。云 OSS、百炼、LeRobot 导出、生产规模与真机尚未实测。Prefect 临时服务曾在退出时记录清理取消，后续完整运行正常结束。

## 5. 本地 kind 部署

Podman 托管 kind-kind-cluster。Helm 发布名 lab，使用 argo-workflows 2.0.22 和 kind/argo-values.yaml（Argo v4.1.8，命名空间 embodied）。Prefect 3.4.25 和常驻执行器在 embodied-prefect，kind/lab.yaml 提供服务与存储。单节点 RWO 卷、SQLite、Argo server 认证和本地 HTTP 仅适用于可信开发集群。Argo CRD 属于集群级资源。无外网 Ingress。

转发断开后执行 `sh kind/ui.sh`，打开 [Argo](http://127.0.0.1:2746/workflows/embodied) 或 [Prefect](http://127.0.0.1:4200/deployments)。提交模板 arm-build-444e10e50914b815 或运行 arm-training-data/kind-demo。每次运行写独立目录。Prefect 用 flow.serve，单次并发一个 Flow、四个任务线程，未部署 Kubernetes Worker 池。结果在 arm-runs 卷 /runs/<flow-run-id>/dataset。Argo 使用 arm-data 卷 /data/runs/<workflow-uid>。

Argo arm-run-p5m4p 成功，Prefect 2738e7cb-03dd-41b6-934b-19ecdc2bced4 完成，版本均为 9a2e2fc0b2c88cc58a42a790ab00157bc8482d21fd48a33cb4bedf4e5a163349。与 macOS 文件摘要不同，解码后 80 帧图像和对应行字段均一致。kind/runner.yaml 中的镜像摘要属于本机仓库。重建时先构建 localhost/arm-lab:v1，再用 podman build -f kind/Runner.Dockerfile 构建执行器，两者推至本地仓库后更新镜像摘要。
