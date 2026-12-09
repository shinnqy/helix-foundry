# 第 1 章：全局地图

2026 年 10 月 21 日，销售想知道：**Brightmoor 还有多少席位，续约时想减到多少？最迟哪天需要书面通知？** 打开 Acme 的续约纪要，客户提出从 120 席减到 80 席。其中一个数是请求，一个数也是订阅表里正在付费的数量。合同又单独规定了通知期。做出业务判断，需要同时看行、原文和生效日期。[续约纪要](../backend/sample/acme/Brightmoor%20renewal%20call%202026-10-21.md) · [原始订阅数据](../local/acme/acme.sql)

## 1.1 先从使用者的位置看一遍

数据管理员在 Add data 里填写 PostgreSQL 配置。浏览器向同源 `/papi` 发起请求，后端保存连接。点同步后先得到一条有编号的任务；后台程序稍后把表放进对象存储。再上传合同，指定建模目标，让 Foundry 把“订阅属于客户”“这份合同约束哪个客户”写成定义和来源映射。加载完成后，业务人员在 Explorer 打开客户，或者在 Ask 提出开头的问题，沿答案的引用回到证据。

| 走到哪一步 | 手上多了什么                                           | 为什么下一步需要它                         |
| ---------- | ------------------------------------------------------ | ------------------------------------------ |
| 保存数据源 | `connectorId`                                          | 重启后仍能找到同一连接及其凭证             |
| 同步关系表 | `syncId`，表的行数、主键和快照位置                     | 建模能指明读的是哪次同步的 `subscriptions` |
| 接入合同   | `setId`、`documentId`、文件与页文本                    | 表只有席位和期限，通知条款要读原文         |
| 生成本体   | `versionId`，其中有 `ontology.toml` 和 `mappings.toml` | 一份表怎样成为实体和关系，可以版本化       |
| 加载和查询 | `loadId`                                               | 后续的读、审核和问答可以指向同一次加载     |

## 1.2 再从程序入口看一遍

```text
foundry -config … → main → load → run
                                 ├─ newFront → REST/gRPC → api.Service → MySQL
                                 └─ buildWorkers → sync / document / ontology / graph / ask
浏览器 → /papi → 工作区 API                 │
                           原始行与文件 → 对象存储
                              草案与加载 → Ontology Agent → 受控查询代理 → HelixDB
```

MySQL 保存连接器、任务和版本等需要跨进程恢复的状态。对象存储保存快照和文件字节。HelixDB 承接图查询。`cmd/foundry` 把 API 和多个 worker 装配在同一个进程；图中分开画，是为了看清谁受理请求、谁执行耗时工作。Ontology Agent 通过 gRPC 与 Go 后端协作，其内部引擎由独立服务提供。[命令入口](../backend/cmd/foundry/main.go) · [进程装配](../backend/cmd/foundry/run.go)

## 1.3 顺着一条订阅，找到第一行代码

在 `local/acme/acme.sql` 搜索 `SUB-2028`，记录客户键 `ACC-1023`、`seats=120` 和 `current_term_end=2026-11-30`。再读续约纪要的 _What they asked for_ 和 _Notice_。暂时不用记表结构。只要能回答：如果一次查询只给出“80 席”，还需要哪份证据判断它已经生效，还是客户刚提出的要求？

然后打开 [main.go](../backend/cmd/foundry/main.go)。它只做参数解析、读取配置和调用 `run`。下一章就从这个调用建工程。先按[跟写说明](README.md)准备 `LEARN` 和 `LAB`。

[下一章 · 启动入口、配置与可运行骨架](02-walking-skeleton.md)
