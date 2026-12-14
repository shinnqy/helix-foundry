# 附录 A：接口、标识与源码入口

写代码或跑验收命令时，遇到“这个接口挂在哪条路径”“这几个 ID 到底有什么区别”随时翻这张速查表。

在操作终端中，`F=$(cat "$LAB/foundry-url")` 指向 `/v1/workspaces/{workspaceId}/foundry`；从第 7 章起，`ONT=$(cat "$LAB/ontology-url")` 指向 `$F/ontologies/{ontologyId}`。完整请求体、枚举和错误码以[固定版本的 Foundry REST 契约](../contract/foundry.swagger.json)为准。

## 一、全链路 REST 接口速查

| 目的 | 方法与路径 | 本步产出 / 下一步要用什么 | 对应章节 |
| --- | --- | --- | --- |
| 测试连接与发现表 | `POST $F/connectors:test` | `discovery.tables`（表名、列、主键与外键） | [第 3 章](03-connectors-and-sync.md) |
| 保存与查回连接 | `POST $F/connectors`、`GET $F/connectors/{id}` | `connector.id`（重启后继续复用） | [第 3 章](03-connectors-and-sync.md) |
| 手动发起同步 | `POST $F/connectors/{id}:sync` | `sync.id`（异步任务号） | [第 4～5 章](04-sync-and-snapshots.md) |
| 轮询同步与看差分 | `GET $F/connector-syncs/{id}` | `sync.status`、`rowsSynced`、发生变化的表与行数 | [第 4～5 章](05-incremental-sync.md) |
| 创建文档集 | `POST $F/document-sets` | `set.id`（可被多个本体共享引用） | [第 6 章](06-files-and-documents.md) |
| 三段式上传文档 | `POST $F/documents` → `PUT <upload.url>` → `POST $F/documents/{id}:complete` | `document.id`、原件字节与校验状态 | [第 6 章](06-files-and-documents.md) |
| 创建本体 | `POST $F/ontologies` | `ontology.id` | [第 7 章](07-ontology-modeling.md) |
| 发起与续跑建模 | `POST ${ONT}:generate`、`POST $ONT/generations/{id}:answer` | `generation.id`、`generation.resultVersionId` | [第 7 章](07-ontology-modeling.md) |
| 创建与查看加载 | `POST $ONT/loads`、`GET $ONT/loads/{id}` | `load.id`、`load.versionId`、状态与 `jobs` | [第 8 章](08-helixdb-and-knowledge-graph.md) |
| 读取图实体与证据 | `POST $ONT/loads/{loadId}:read` | 每个读操作的 `outcome`、实体属性、规则与来源证据 | [第 9 章](09-graph-exploration.md) |
| 拉取审核与提交裁决 | `GET $ONT/reviews`、`POST $ONT/reviews/{reviewId}:settle` | `reviewKey`、原文与候选、持久化决定及重送进度 | [第 10 章](10-data-governance.md) |
| 发起提问与拉事件 | `POST $ONT/questions`、`GET $ONT/questions/{id}/events`、`GET $ONT/questions/{id}` | `question.id`、绑定的 `loadId`、推理事件与带引用结果 | [第 11 章](11-business-recall.md) |

## 二、最容易混淆的三组标识

1. **`connector.id` vs `sync.id`**：`connector.id` 代表数据源本身（跨重启、跨章节一直复用）；`sync.id` 只代表**某一次数据搬运**，同一个连接可以反复触发多次同步。查询 `GET $F/connectors/{id}` 看到的表元数据会告诉你当前快照是哪次 `syncId` 发布的。
2. **`generation.id` vs `version.id` vs `load.id`**：
   - `generation.id` 是**一次建模任务**（可能经历多轮问答）；
   - `version.id` 是它产出的**不可变本体定义**（`ontology.toml` + `mappings.toml`）；
   - `load.id` 是按某个版本在**某一时刻的数据快照上构建出的具体图实例**——把版本设为 `current` 与加载完成进图库是两个独立动作。
3. **`clientToken`（客户端幂等键）vs 服务端实体 ID**：`clientToken` 由调用方为同一点击动作保持不变，用于网络超时重放时取回同一个 `load` / `question`；一旦拿同一个 `clientToken` 换了不同的版本或问题内容，服务端会直接报 `InvalidArgument` 拒绝。

## 三、JSON 编码与双层契约注意事项

- **grpc-gateway 约定**：所有 REST JSON 字段统一为 `camelCase`，且 `int64` 数值在 JSON 里默认序列化为**字符串**（如 `"1"`），写 `jq` 断言时注意类型匹配。
- **双层 JSON 载荷**：`ReadFoundryGraph` 的 `readsJson` / `resultJson` 以及问答结果 `resultJson` 外层是字符串、内层才是符合 [Ontology Agent 契约](../contract/ontology_agent)的 JSON 载荷；先解开外层字段，再按契约解析内层。前端消费类型可对照 [src/shared/foundry-read.ts](../src/shared/foundry-read.ts)。
