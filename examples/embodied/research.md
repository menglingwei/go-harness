# 从采集到训练集：具身数据管线调研与测试

[中文](research.md) · [English](research.en.md) · [部署手册](README.md) · [平台设计](design.zh-CN.md)

## 一个能检验架构的问题

收到五条机械臂示教轨迹，其中一条的关节状态比控制指令早了 20 ms。工作流成功时，训练端应该看到几条轨迹？这个实验要求看到四条。第五条必须保留拒收原因，且不能污染动作统计。若第五条处理任务直接消失，整个版本应拒绝发布。这两个结果区分了已知的数据质量问题和计算故障。

![时间对齐与训练验证轨迹](alignment.png)

左图从 MCAP 计算每条轨迹最旧的匹配观测。虚线是实验设定的 10 ms 上限。右图从已发布分片读回肩关节角，蓝色为训练，绿色为验证。每条 20 帧。线性运动由脚本合成，不代表真机噪声、动作难度或通用阈值。

## 如何选执行引擎

| 决策 | Argo Workflows | Prefect |
|---|---|---|
| 工作单元 | 容器模板，按步骤指定镜像和资源 | Python Flow 和 Task，适合动态分支 |
| 本次部署 | plan、5 个 prepare、publish 共 7 个 Pod | 常驻 Runner 接单，子 Flow 以 4 个线程调度 5 个 prepare |
| 扩展路径 | 按时长和字节分片，限制并行数，GPU 常驻批推理 | 用 Work Pool 分离部署环境，需要独立 GPU 时显式拆作业 |
| 主要风险 | 细粒度任务的 Pod 启动与存储开销 | 进程内内存竞争与本地路径依赖 |

实验室频繁修改 Python 逻辑时先用 Prefect。已有 Kubernetes 且需要隔离依赖和资源的批处理用 Argo。只保留一个任务的重试负责人。对照 [Argo 模板](https://argo-workflows.readthedocs.io/en/latest/workflow-templates/)、[动态循环](https://argo-workflows.readthedocs.io/en/latest/walk-through/loops/)、[Prefect 并发](https://docs.prefect.io/v3/how-to-guides/workflows/run-work-concurrently)与[执行环境](https://docs.prefect.io/v3/concepts/work-pools)。本实验没有控制冷启动、缓存和硬件变量，不能据此给引擎做性能排名。

## 选择数据与算子

| 研究问题 | 数据或工具 | 先验证什么 |
|---|---|---|
| 训练能否读回 | [PushT](https://huggingface.co/datasets/lerobot/pusht) 和 [LeRobot v3](https://huggingface.co/docs/lerobot/lerobot-dataset-v3) | Episode 偏移、视频索引、动作维度、统计量 |
| 真机采集是否可信 | [DROID](https://droid-dataset.github.io/) | 对齐多视角相机、标定版本与控制信号 |
| 双臂数据如何扩展 | [AgiBot World](https://github.com/OpenDriveLab/AgiBot-World) | 左右臂顺序、夹爪约定、按时长分片 |
| 能否跨构型混合 | [Open X-Embodiment](https://robotics-transformer-x.github.io/) 和 [Octo](https://github.com/octo-models/octo) | 绝对与增量、坐标系、单位、控制模式和采样权重 |
| 泛化是否改善 | [LIBERO](https://huggingface.co/docs/lerobot/libero) 和 [RoboCasa](https://robocasa.ai/) | 固定任务、种子和环境，隔离测试资产 |
| 如何利用人类视频 | [EPIC-KITCHENS](https://epic-kitchens.github.io/2020-100) 和 [Cosmos Curator](https://github.com/NVIDIA/cosmos-curator) | 动作语义、去重、时段标注。不能直接推断关节真值 |

这些是候选来源。样例只读取自定义 MCAP。接入外部数据前按版本核对许可、访问、衍生与再分发条件，先用一条轨迹做单位与动作方向的回放验收，再做整批转换。

## 大模型替代什么

把“抓取失败”拆成可测的事实。时间戳是否单调、关节是否越界用数值规则。物体是否移动用跟踪器。是否抓错杯子需要结合指令和画面，可交给 VLM。三帧无法确认中途滑落时应返回 unknown，不能将未知当作失败标签。模型提出的过滤规则要在独立标注集验证后才能启用。

用同一份双人复核样本比较规则、专用视觉模型、混合路由和全量 VLM。按场景报告有效轨迹误删率、异常漏检率、待复核比例和每有效小时成本。成本分子包括解码、推理、存储和人工费用，分母为最终接纳时长。用冻结的仿真任务复测策略，避免把标注更流畅误判成训练收益。

## 测试顺序与失败判据

先按运行手册创建 Python 3.11 环境并安装 requirements-tools.txt。下面从 examples/embodied 执行，首次运行使用空目录。

 ```sh
sh demo.sh
python -m unittest -v
python -m pip install matplotlib==3.10.6
python plot_demo.py work/demo
python -m pip install -r requirements-prefect.txt
PREFECT_SERVER_ANALYTICS_ENABLED=false python prefect_flow.py work/demo/raw work/prefect
cmp work/demo/run/manifest.json work/prefect/manifest.json
```

1. 检查 4 条接纳、arm-4 被标为 stale_state，训练动作均值为 0.26 和 0.095 rad。重复执行相同输入应保留原版本。
2. 阅读[六项行为测试](test_pipeline.py)，核对篡改、场景泄漏、缺失回执、输入漂移、模拟 OSS 发布顺序、计费未知与模板校验。模型超时不得触发第二次推理。
3. 按[部署手册](README.md)在 kind 检查两份 manifest。固定环境比较字节。跨平台摘要不同时，逐项比较解码像素、关节状态、动作、时间戳和集合划分。逻辑内容相同也不能混用快照 ID。
4. 生产前还需注入 Pod 丢失、中断上传、重复提交、数据授权撤销和条件回滚。云端账单、真实训练端读回、真机安全分别验收。以上是待验证项。
