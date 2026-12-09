# 附录 A：接口、标识与源码入口

在操作终端使用 `F=$(cat "$LAB/foundry-url")`。它的值以 `/v1/workspaces/{workspaceId}/foundry` 结尾。`ONT=$(cat "$LAB/ontology-url")` 从第 7 章开始可用，其值以 `/ontologies/{ontologyId}` 结尾。所有请求体、状态和错误详情以[固定版本的 Foundry REST 契约](../contract/foundry.swagger.json)为准。

| 目的           | 方法与路径                                                                         | 下次要用什么                                  |
| -------------- | ---------------------------------------------------------------------------------- | --------------------------------------------- |
| 测试连接       | `POST $F/connectors:test`                                                          | `discovery.tables` 中的表、键和外键           |
| 保存与重开连接 | `POST $F/connectors`、`GET $F/connectors/{id}`                                     | `connector.id`                                |
| 手动发起同步   | `POST $F/connectors/{id}:sync`                                                     | `sync.id`                                     |
| 等待及比较同步 | `GET $F/connector-syncs/{id}`                                                      | `sync.status`、`rowsSynced`、有变化的表       |
| 创建文档集     | `POST $F/document-sets`                                                            | `set.id`                                      |
| 上传           | `POST $F/documents`，向返回的 URL 发送 PUT，再 `POST $F/documents/{id}:complete`   | `document.id` 及其所属集合                    |
| 创建本体       | `POST $F/ontologies`                                                               | `ontology.id`                                 |
| 发起与继续建模 | `POST ${ONT}:generate`、`POST $ONT/generations/{id}:answer`                        | `generation.id`、`generation.resultVersionId` |
| 请求加载       | `POST $ONT/loads`、`GET $ONT/loads/{id}`                                           | `load.id`、`load.versionId`、状态与 jobs      |
| 读取图         | `POST $ONT/loads/{loadId}:read`                                                    | 每个读操作的 outcome，实体及证据              |
| 审核与决定     | `GET $ONT/reviews`、`POST $ONT/reviews/{reviewId}:settle`                          | `reviewKey`、候选、决定和应用进度             |
| 提问与轮询     | `POST $ONT/questions`、`GET $ONT/questions/{id}/events`、`GET $ONT/questions/{id}` | `question.id`，其 load、事件和结果            |

### 三种容易混用的值

- `sync.id` 标识一次搬运；同一 `connector.id` 可以产生多次搬运。连接详情的表元数据还能告诉你当前快照由哪次同步维护。
- `generation.id` 标识建模任务。`version.id` 标识它留下的定义。`load.id` 标识按一个版本构建的图；版本被设为 current 与加载完成是两个动作。
- `clientToken` 由调用方为同一次操作保持稳定。它和服务端生成的实体 ID 各自有作用。不同请求是否支持幂等重放以及发生冲突时的行为，要读对应 RPC。

### JSON 与外部引擎

grpc-gateway 使用 camelCase，许多 int64 值在 JSON 中是字符串。图服务的 `readsJson` 和 `resultJson` 各自承载一层 JSON 文本。先解开外层响应，再按 [Ontology Agent 契约](../contract/ontology_agent)解析内部数据。页面如何消费这些结果可参考 [Foundry 读取类型](../src/shared/foundry-read.ts)。
