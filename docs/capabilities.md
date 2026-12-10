# 实现与验证范围

以下按可观察行为列出入口、验证位置和适用边界。测试使用真实 NATS Server 2.15.2；域代理故障注入仍由真实服务器保存数据、维护 Consumer 并生成消息元数据。

| 能力 | 实现入口 | 自动验证 |
| --- | --- | --- |
| 分片增量解析、二进制、重复 Headers、畸形/截断帧、长度边界 | 根包 Decoder、Headers 与命令编码 | protocol_test、MoonNATS_test；integration 的 native/JS 二进制往返；fault_proxy 的传输分片 |
| 通配符、队列组、自动退订 | client.subscribe、unsubscribe | integration、recovery 的队列分工、条数限制与重连恢复 |
| 请求响应、无响应者、超时与取消 | client.request、reply | integration、scope_regressions 的超时/取消后订阅数量；client_faults 的排队与网络异常 |
| TCP、TLS、WebSocket | client 的 native/JS 传输 | integration、ws_integration、浏览器发行包实际运行；auth_integration 的 TLS 信任与主机名拒绝 |
| NKey、JWT、标准 creds、动态凭据、TLS-first | auth、Credentials、Options.credentials | 签名向量与凭据格式单元测试；auth_integration 的真实 nonce 认证与 TLS-first；recovery 重启时切换服务器密码 |
| 心跳、发现、重连、订阅恢复 | client.read_loop、recover、flush | recovery 的断线与重启；fault_proxy 的 Lame Duck；test_cluster 的单种子发现与节点故障 |
| 有界背压、慢消费者、可选断线缓存 | client.send、dispatch、publish | recovery 的缓存边界与慢消费者；client_faults 的降配后过滤、顺序与 Flush 超时 |
| Stream/Consumer 管理、类型配置与分页 | JetStream、StreamConfig、ConsumerConfig | 配置序列化单元测试；scope_regressions 的真实配置更新与多页结果；extended_integration 的账号及资源列表 |
| 发布确认、去重、并发发布 | publish、publish_reliably、with_publisher | integration；jetstream_faults 的丢失 PubAck、重复确认与不确定结果；worker_benchmark 与集群负载 |
| 持续 Worker、成功确认、失败重投、停止收尾 | consume、consume_reliably、WorkControl | extended_integration 的失败处理与确认续期；recovery 的持久任务恢复；test_cluster 的 Worker 崩溃及业务幂等记录 |
| Pull、批次结束、到期、字节预算 | Consumer.fetch、pull_each | pull_order 对真实回复固定乱序；检查实际数据缺失仍超时，不返回伪完整批次 |
| Push、心跳、流控、关闭 | push_consumer、PushReader | extended_integration 的流控/心跳；scope_regressions 的在读/排队关闭、重复关闭、外部删除、失败清理重试及不删除其他 Consumer |
| Ordered Consumer 恢复 | ordered_consumer、OrderedReader | ordered_lifecycle 的序号恢复、404 重建、取消、并发关闭、创建结果不确定与删除重试；recovery 的服务器重启 |
| KV 条件更新、历史、删除/清理后重建 | Bucket.create/update/get/history/delete | integration 的 CAS、DEL/PURGE 与重建；scope_regressions 强制每批一条，核对完整历史及删除标记 |
| KV 当前值与增量 Watch | Bucket.watch、Watch | integration；scope_regressions 的失败创建清理、关闭终止读取和重复清理 |
| 配置初始快照、更新及重连重同步 | config_cache、ConfigCache | extended_integration 的空/非空 Snapshot、更新、删除、键数边界和 TTL；cache_lifecycle 的关闭竞态；recovery 的断线重同步 |
| 对象流式传输、覆盖、大小限制及 SHA-256 | put_stream、get_to、put、get | integration 的分块/空对象/覆盖与损坏检测；scope_regressions 的数据源/接收端失败；object_upload_integration 与 object_upload_faults 的容量/本地拒绝、取消、确认丢失、查询超时/404和清理失败 |
| 对象元数据更新、重命名、Headers | update_metadata、get_info、watch | scope_regressions 的重命名、名称冲突、删除名称复用、重复 Headers 与内容不变；oracle.py 验证官方客户端读取重命名数据与 Headers |
| 对象修改时间 | get_info、list、Watch.next | scope_regressions 写入错误的客户端 mtime，再检查查询、列举及 Watch 使用服务器时间 |
| 对象与 Bucket 链接 | add_link、add_bucket_link、linked_bucket | object_link_lifecycle 的两类接口与七种目标名称状态、固定别名换版/回滚；oracle.py 的官方 SDK 互操作 |
| 对象列举、元数据订阅、封存 | list、watch、seal | integration、object_link_lifecycle；scope_regressions 强制短批次列举 70 个对象，并检查删除标记过滤 |
| 标准微服务发现与状态 | with_service、Service.info | 九种 PING/INFO/STATS 主题；micro_oracle 的独立 nats-py 发现与统计；SemVer 和字符串元数据验证 |
| 微服务错误与停止收尾 | Response.error、Service.stop | extended_integration 的标准错误与在途请求；scope_regressions 在处理器未结束时停止服务，核对晚到请求无响应者、原请求正常结束及元数据不可变 |
| 诊断 CLI、文件传输、版本和错误状态 | cmd/moonnats | cli_checks 覆盖 Stream/Consumer、显式未 ACK 拉取、KV、二进制文件、拒绝覆盖及损坏下载无残留；test_all 校验 --version 与模块版本一致 |
| Prometheus 指标、可复现性能基准 | Statistics.prometheus、cmd/benchmark | 指标存在性及类型；真实运行固定负载，输出吞吐和毫秒级分位数；worker_benchmark 另核对预取峰值与任务数量 |
| 高负载与复杂集群验证 | scripts/test_cluster.py | 三节点、默认 50,000 条 Core 消息、两批各 6,000 条任务、选主期间发布、节点滚动恢复、三份副本及精确 ACK floor；CI 独立重复三轮并保留每轮结果 |
| 安装、示例、开源发行 | moon.mod、examples、LICENSE/NOTICE/LICENSES | 四后端检查/构建/单元测试；package_smoke 解包导入；distribution_test 校验完整声明并运行发行包；发布后从 Mooncakes 新建工程验证 |

## 可复现命令

固定工具链为 `.moonbit-version` 中的 MoonBit 1.0.0-rc1+3c0520448。完整命令见 [验证说明](validation.md)。

```sh
moon info
moon fmt --check
moon check --target all --deny-warn
moon build --target all
moon test --target all
python scripts/test_all.py
python scripts/test_cluster.py --repetitions 3 --fault-delay-ms 500 --drop-ack-reply --server-trace
```

只运行本次增加的生命周期与完整收集场景，可在启用 JetStream 的测试服务器旁运行：

```sh
moon run cmd/extended_integration --target native -- --scope-only
```

默认地址为 `nats://127.0.0.1:14222`。JS 改用服务器的 WebSocket 地址设置 `MOONNATS_TEST_URL`，然后选择 `--target js`。

## 边界

- 客户端及上层 API 运行于 native/JS；wasm/wasm-gc 验证协议和认证包。JS 使用标准 WebSocket，原生 TLS 与浏览器证书管理遵循各平台能力。
- NATS Core 是实时通信；持久化与至少一次消费由 JetStream 提供，业务副作用仍需幂等。没有跨对象事务、对象元数据 CAS 或跨键原子快照的承诺；同名对象变更由调用方串行执行。
- 配置缓存由持续调用 next 推进；重连后重新发出 Snapshot。普通 Push/Watch 不是永久保存全部离线更新的事件日志；需要恢复视图时使用 ConfigCache，持久任务使用 durable Consumer。
- 测试覆盖具体负载、故障和边界，耗时只用于记录该环境；不据此承诺生产吞吐、任意网络分区下始终可用或不存在其他缺陷。
