# 具身数据管线设计提案 v1

[中文](design.zh-CN.md) | [English](design.en.md) · [运行与证据](README.md)

## 1. 总体设计与决策 ADR-E01

目标是给定一份冻结的采集快照和处理配方，可靠地产生可追溯、可复用的训练集。参考程序只实现单租户、小批量数据路径。以下平台服务、接口和发布策略为独立提案，不属于现有 Harness API。

**保持 Argo Server 原样。** 产品控制台、Python SDK 和 Agent 共用数据服务 API。数据服务负责身份、目录、配方、预算和发布。编译器把批准的配方固化为命名空间内的 WorkflowTemplate，提交器通过 Kubernetes API 创建引用它的 Workflow。控制器解析依赖并创建 Pod，算子读写数据。Argo Server 可提供 UI、日志入口和 API，已有统一 Argo 网关的企业也可通过该 API 提交。同一请求只用一个提交入口。

直接修改 Server 会把数据生命周期绑到引擎升级。只用 CRD 标签也无法对已删除的 Workflow 做长期血缘查询。选独立目录的代价是维护状态同步。按 namespace、name、UID 监听并定时重查，事件丢失后可从目录、工作流和产物重建。验收要模拟断连和删除 Workflow，仍能查到数据版本。Prefect 是实验室替代入口，共用算子和清单。

官方依据：[Argo Server](https://argo-workflows.readthedocs.io/en/latest/argo-server/)、[模板引用](https://argo-workflows.readthedocs.io/en/latest/workflow-templates/)、[执行账号](https://argo-workflows.readthedocs.io/en/latest/service-accounts/)、[动态循环](https://argo-workflows.readthedocs.io/en/latest/walk-through/loops/)、[Prefect 工作池](https://docs.prefect.io/v3/concepts/work-pools)。

## 2. 目录与用户流程

控制台提供五个页面。数据集页按授权、构型、场景筛选并同步回放相机和关节。算子页显示版本、端口、资源、质量证据。配方页连接类型兼容的端口并预估费用。运行页把分片、重试和拒收原因链接到 Argo。发布页比较新旧数据分布、复核标注并切换版本。原型阶段只用模拟数据和模拟审批。

建议用 PostgreSQL 保存下列记录，OSS 保存大对象，镜像进 OCI 仓库。所有唯一键含 tenant，外键也需同租户。目录里只存受控对象引用，短期凭证在执行时发放。

| 记录 | 唯一键 | 主要字段与约束 |
|---|---|---|
| OperatorVersion | name, version | image digest、入口、输入输出 Schema、参数 Schema、CPU/GPU、网络权限、重试类别、测试证据，发布后不可改 |
| DatasetVersion | dataset, version | manifest URI 与摘要、来源版本、许可、机器人标定、场景划分、统计、审核状态 |
| RecipeRevision | recipe, digest | 节点版本、端口连线、阈值、提示词与模型版本、预算、输出契约 |
| Build | request_id | 请求摘要、输入版本、模板、Workflow UID、状态、账单、输出版本 |
| ShardReceipt | build, node, shard, attempt | 输入输出哈希、行数、拒绝原因、耗时、用量、错误类别 |
| ReleaseAlias | dataset, alias | version、revision，带版本条件切换，回滚指回旧版本 |

拟议接口顺序为 POST /operators/versions 注册并审核镜像，POST /datasets/imports 固定来源，POST /recipes/validate 做类型检查、权限和报价，POST /builds 只接收数据版本、配方摘要、受限参数和幂等键，GET /builds/{id} 查分片与费用，POST /releases 按期望旧版本发布。请求身份来自认证上下文。重复键同内容返回原记录，异内容返回冲突。禁止直接透传模型生成的 YAML、镜像、命令和挂载。

## 3. 算子与数据契约

样例以 catalog.json 固定机器人配置和三个算子。argo.py 读取 CPU 请求，固定 DAG 和单一镜像摘要，pipeline.py 负责运行。目录是静态白名单，新增节点还需实现 CLI、修改 DAG、更新版本和测试。正式上架按小样本正反测试、资源压测、镜像审核、签名、发布顺序进行。编译器逐边校验类型、维度、单位、时钟、动作定义与兼容版本，拒绝有环图和缺失转换。复用算子可拆成独立 WorkflowTemplate，以 templateRef 固定版本名。

输入以 sample.py 为样本。source.json 含 profile=arm-json-v1 和 episodes 数组。每条含 id、scene、split、task，文件名为 id.mcap。每个文件一条轨迹。state、command 是双关节弧度绝对值 JSON 数组，front 是 64×64 RGB PNG，共用 MCAP log_time 纳秒时钟。禁止直接套用 ROS 2 CDR、多时钟或其他控制模式。真实适配器要解析消息定义、校准漂移、固定标定版本并记录动作生效时刻。

plan 固定输入摘要，拒绝重复文件与跨集合场景。prepare 以 10 Hz 指令为锚点，只取不晚于它的最新观测，超过 10 ms 隔离，检查顺序、维度、有限值和 0.3 rad 目标偏差。阈值仅为示例。publish 要求所有分片有回执、两个集合非空，校验字节与行数，仅用训练集算动作统计。已知质量问题进 rejected，损坏或无法解析令构建失败。版本摘要覆盖输入计划、算子修订、接纳分片和统计。输出是自定义 Parquet，LeRobot v3 由独立导出器转换。

## 4. 扩展到完整训练周期

| 阶段 | 候选算子与数据 | 发布检查 |
|---|---|---|
| 采集 | ROSBag、MCAP、HDF5、RLDS、LeRobot，DROID 和 AgiBot 小样本 | 来源授权、字节摘要、标定、传感器完整性 |
| 对齐和质检 | 多相机同步、插值、丢帧、冻结、模糊、空闲、近重复、轨迹切分 | 同场景、同源片段、近重复簇不得跨集合 |
| 动作 | 正逆运动学、绝对与增量转换、夹爪、重定向、动作分块，Open X-Embodiment | 回放验证坐标系、可达性与夹爪方向 |
| 标注 | 检测、跟踪、分割、深度、VLM 指令和失败阶段，Ego4D 仅辅助理解 | 人工抽检，保留证据时间与不确定结果，人类视频无机器人控制真值 |
| 构建 | 去重、配比、按场景划分、训练统计、LeRobot/RLDS，PushT 冒烟 | 训练端读回、帧数、标注对齐与无泄漏 |
| 仿真 | RoboCasa、ManiSkill、Isaac Lab，场景生成、光照材质和物理随机化 | 固定种子、资产许可、合成来源，隔离评测资产 |
| 训练评测 | ACT、扩散策略、VLA 微调、PPO，LIBERO 回归 | 固定模型与环境，独立 A/B 实例比较成功率、碰撞、延迟和失败视频 |
| 真机反馈 | 预约、健康检查、授权实验、失败挖掘、补采新版本 | 本地控制器负责安全互锁和急停，失联核实设备，无自动重发 |

LLM 可提出配方或生成待审核代码。CPU 处理确定性数值，GPU 或 Ray 批量处理感知，VLM 只处理需要语义判断的样本。计费网关按输入摘要、模型、提示词、抽帧和输出契约缓存，调用前预留最高费用并限制并发，收到回执后结算。超时冻结该笔额度并核实。标注经人工或独立评测批准后，以父版本和标注摘要生成新版本。对同一人工标注样本比较规则、专用模型、混合策略与全量 VLM 的漏检、误删、每有效小时成本和下游成功率。

## 5. 可靠性、规模与验收

示例限制 256 条小轨迹，4 路并行。生产按字节和时长切清单，withParam 只传有限分片 ID，大批次分层调度。文件走 OSS，热缓存用共享盘。按租户拆分工作账号、卷、网络和配额，禁止客户端任意提交 Pod 配置。执行账号与模板发布、数据发布账号分离。样例共享卷假设所有写入者可信，不能提供多租户隔离。

正式提交先事务写 Build 和 outbox，按请求生成稳定 Workflow 名。提交超时按名称及请求摘要核实再绑定 UID。取消先阻止新任务和发布，向引擎请求停止，核实外部作业。重试只复用输入与代码摘要一致且校验通过的分片。样例 generateName 只用于手动演示。生产发布先写不可变对象，再由独立服务重验覆盖率、拒收比例、质量门槛和许可，事务登记版本并条件更新别名。失败遗留对象延迟回收。Argo 成功只表示任务完成。

若接入 Harness，建议一个 Task 跟踪用户目标，一个 Execution 固定输入和配方，ADK Run 经代码网关提出提交 Action。持久化意图后才提交。等待期间释放执行资源，状态变化按 UID 去重并唤醒，恢复先查未知效果。发布另走精确版本审批。沿用 execution_seq 排序，禁止 Agent 放宽门槛或创建第二套循环。

上线顺序为先用真实小样本核对时钟与训练读回，再在隔离集群验证 Pod 中断、断网、重复提交、越权与回滚，随后验证标注预算、人工抽检与 GPU 吞吐，最后开放仿真和审批真机。记录有效小时成本、等待与执行 P95、拒收分布、漏检、重复计费和快照缺口。缺失输入、未决副作用、泄漏或未批准发布都应阻断上线。
