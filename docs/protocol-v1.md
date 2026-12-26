# Tau Sync Server HTTP / WebSocket 协议

普通同步使用字节对象接口。协商归档能力后，服务会核验资料库范围、事件时钟、恢复材料及对象引用。HTTP 和 WS 的 namespace 必须由同一鉴权配置授权。对象字节通过 HTTP 传输，WS 只发送无状态唤醒信号。

## 鉴权与作用域

HTTP 请求携带 `Authorization: Bearer <token>` 和 `X-Tau-Namespace: <namespace>`。空间由 1～128 个英文字母、数字、下划线或连字符组成。每个令牌只能访问配置的空间；服务端恒定时间比较令牌摘要。URL Query 中禁止 Token 和 Authorization。公网必须部署 HTTPS/WSS。

对象 key 是 UTF-8 相对路径，最多 4096 字节，拒绝绝对路径、反斜线、控制字符、空路径段及 `.` / `..`。各段分别 URL 编码。目录前缀允许末尾 `/`。存储文件通过 `os.Root` 约束，符号链接也不能越出字节根目录。

## HTTP

| 请求 | 输入 | 成功响应 |
| --- | --- | --- |
| `PUT /v1/objects/<key>` | 原始字节；可选 `If-None-Match: *` | `200 {"ok":true}` |
| `GET /v1/objects/<key>` | 无 | 原始字节、Content-Length、摘要 ETag |
| `HEAD /v1/objects/<key>` | 可选 `X-Tau-Challenge` | 相同长度与 ETag，无正文。提供挑战时另返回 `X-Tau-Proof` |
| `POST /v1/proofs` | `{"challenges":[{"name":"key","nonce":"…"}]}` | `{"proofs":[{"name":"key","proof":"…"}]}` |
| `DELETE /v1/objects/<key>` | 无 | `200 {"ok":true}`，不存在也成功 |
| `GET /v1/objects?prefix=...&after=...&limit=...` | 可选前缀、排他路径游标、1～256 条限制 | `{"files":[{"path":"...","size":1,"hash":"...","lastModified":0}],"next":"..."}` |
| `POST /v1/objects/delete` | `{"names":["key"]}`，最多 256 个不重复 key | `{"deleted":["key"]}` |
| `GET /v1/changes?cursor=...&limit=...` | 可选不透明游标、1～256 条限制 | 见下节 |
| `GET /healthz` | 不要求鉴权 | `200 {"ok":true}` |
| `GET /readyz` | 不要求鉴权 | 索引／字节存储就绪为 200，停止或异常为 503 |
| `GET /metrics` | 需要鉴权 | 全局连接数、请求／错误数、上传／下载字节数，无空间和业务内容 |

客户端每次挑战生成独立的 32 字节随机数，按小写十六进制发送。服务端在本次请求的授权空间读取实际完整对象，返回 `SHA-256(UTF8("tau-object-v1\n" + nonce + "\n" + key + "\n") || 原始字节)` 的小写十六进制形式。`key` 为 URL 解码后的相对路径，`||` 表示字节拼接。挑战响应禁止缓存。HEAD 省略挑战头时按普通请求处理，空值、重复或格式错误的挑战在查询对象前返回 400，存储读取失败或长度不符返回 503。客户端只在本轮响应与独立计算的结果一致时使用本地副本，缺少证明或结果不一致时仍需 GET。普通 HEAD 和旧服务返回的 ETag 仅代表写入时的摘要。

批量挑战使用同一授权空间，JSON 请求体最多 128 KiB，每批 1 到 16 项，原始对象名和随机数各自不能重复。服务端按实际存储的对象长度限制合计 8 MiB，超出返回 413，格式不合法返回 400。每项从实际字节独立计算与单页 HEAD 相同的摘要。缺失或不可完整读取的对象返回对应的 `proof: null`。响应禁止缓存。客户端按对象名对账，缺项、单项为空或摘要不符时重新 GET 对应原件。重复、越界或无法解析的回执使整批无效。旧服务没有批量端点或批次无效时客户端使用新的随机数逐项挑战，无法取得有效证明时完整下载。

不可变创建已存在相同字节时幂等成功，存在不同字节时返回 412；普通 PUT 可以覆盖。相同字节重复 PUT 不制造新变更。一个 PUT 的对象元数据与变更日志同事务提交；批量 DELETE 的元数据、删除墓碑与序号同事务提交。字节先写临时文件、fsync、原子 rename 并 fsync 目录，再使元数据可见。索引提交后才广播；广播失败不影响可补拉性。删除后的旧物理版本通过耐久垃圾清单回收，失败会重试；未确认索引结果时不擅自删除可能已引用的新字节。

默认单对象上限 128 MiB、请求头 16 KiB、HTTP 读写期限 60 秒、批量删除正文 2 MiB。客户端仍需遵守 Tau 自己的对象及网络预算。按实际 TCP 来源 IP 做有界速率限制，不信任调用方提供的转发 IP；同一反向代理后的用户共享该限制，可调整配置。

## 资料库归档

客户端用原授权头和 `X-Tau-Automatic: 1` 向 `POST /v1/archive` 发送 JSON 命令。`capability` 按库根返回是否支持自动登记、目标身份和接管状态。没有接口或不支持时继续普通同步。支持时，插件在当前会话使用宿主保存的独立凭据，通过 `X-Tau-Device` 传递。凭据不得进入 URL、配对码或日志。

- `joining` 暂缓普通资料库切换，`status` 核实当前设备，`enroll` 将本机凭据绑定到已发布的设备进度。服务依据云端原件重算未移除的成员。只有原件和成员都已核实才切换。切换后写入需复核设备，已保护的对象不能直接覆盖或批删。
- `read` 读取正式起点与进行中的任务，`register` 登记新配对设备，`stage` 保留待上传事件引用的字段。成员变化撤销尚未提交的任务。
- `claim` 领取一轮任务。`commit` 核对当前任务、成员、边界和恢复依赖，通过后发布新根。`collect` 根据正式根和未归档事件计算可移除的对象，命令不接受删除清单。
- Worker 返回 HTTP 202 和 `pending: true` 时，插件重复原命令。只有重新读取正式状态才能确认发布。逻辑回收在索引事务内完成，物理删除等待现有读写租约结束并由 alarm 重试。

## 增量游标

首次不带 cursor 的调用返回 `{"changes":[],"cursor":"opaque"}`，表示当前索引位置。客户端先取得该位置，再执行完整 list 基线；期间发生的变更会在该位置之后补拉，重复读取由客户端去重。

后续调用返回：

```json
{"changes":[{"path":"object/key","type":"put"},{"path":"obsolete/key","type":"delete"}],"cursor":"opaque-next","hasMore":false}
```

`cursor` 绑定存储世代、namespace 和严格单调的日志序号，客户端不可解释或比较其字符串。按 seq 分页而非 key 字典序，后加入但名字更早的对象也会被发现。`hasMore=true` 时页非空且游标前进；最后一页位置覆盖本次观察到的高水位。客户端只有在读取和耐久接纳完成后才确认该页位置。

日志按保留期裁剪，同时保存已裁剪水位；删除日志或对象不会回退序号。旧 cursor 落在已裁剪区间、超出当前高水位或属于旧存储世代时，返回 `{"changes":[],"cursor":"current-head","resetRequired":true}`。客户端丢弃该位置作为增量确认的用途，重新取得头位置并 list 完整核对。跨 namespace 或格式错误的 cursor 返回 400；普通服务重启保留原世代，索引重建更换世代。

客户端游标可只放会话内存。冷启动重做基线，业务收件由 Tau 耐久去重。删除墓碑表示物理对象移除，不是业务删除或 GC 授权。

## WebSocket `/v1/ws`

URL 不接受 Query。建立连接后，客户端必须在默认 5 秒内发送文本首帧：

```json
{"type":"auth","token":"<access-token>","namespace":"default"}
```

可选握手 `Authorization: Bearer <token>` 代替帧内 token，namespace 仍由首帧指定。客户端使用首帧方式可避免依赖浏览器自定义 Header。服务端先鉴权并注册空间订阅，再发送 `{"type":"authenticated","heartbeatMs":15000}`，其中 heartbeatMs 表示配置的心跳周期。插件据此设置失活期限，收到确认后报告 `connected`，宿主必须立即补拉，不能仅等待下一条推送。

对象变更后只发送 `{"type":"change"}`。信号可重复、合并、乱序或丢失，不携带业务字节，也不授权推进 cursor、应用水位或 GC。服务端按空间广播，为每个订阅合并尚未发送的唤醒。连续写入停止后仍会发送最后一次唤醒。心跳只用于检测连接是否存活。

服务端默认每 15 秒发送 `{"type":"ping"}`，客户端回复 `{"type":"pong"}`；默认 45 秒无有效回复关闭。首帧与后续帧上限均为 4096 字节。错误鉴权或协议违规使用 1008；订阅需要重建时使用 1013；优雅停机使用 1001。网络断开可能没有 close 帧，客户端必须按失活检测重连。

客户端暂停／切后台主动取消订阅与网络；重连采用有界指数退避和抖动，成功鉴权后复位。WS 失败只降级定时补拉，不更换提供方或清空本机复制状态。

## 错误与停机

错误正文仅包含稳定码 `{"error":"..."}`，不回显请求、令牌、对象 key、配置或业务正文：

| 状态码 | 错误码示例 | 客户端处理 |
| --- | --- | --- |
| 400 | `invalid_object_key`、`invalid_cursor`、`invalid_list`、`invalid_delete`、`credential_query_forbidden`、`invalid_socket_query` | 修正输入，不盲目重试 |
| 401 | `unauthorized` | 检查令牌及空间权限 |
| 404 | `not_found` | 对象不存在；HEAD 可转换为 false |
| 405 | `method_not_allowed` | 修正调用方法 |
| 412 | `immutable_conflict` | 保留旧原件，回读核验，不覆盖 |
| 413 | `object_too_large` | 遵守对象预算 |
| 429 | `rate_limited` | 退避重试 |
| 500 | `storage_unavailable`、`index_unavailable`、`delete_unavailable` | 保留本机原件并退避重试 |
| 503 | `not_ready`、`object_unavailable`、`connection_limit` | 保留状态，稍后重试 |

收到 SIGINT/SIGTERM 后停止接收新请求，向 WS 发送关闭帧、排空在途 HTTP，再关闭 SQLite。日志只记录事件名、稳定错误码和状态，不记录请求 URI、鉴权首帧、Header 或业务内容。变更索引及对象都是持久状态，WS 连接和通知队列不是恢复依据。
