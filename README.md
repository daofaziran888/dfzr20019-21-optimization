# 桥梁结构监测数据总线服务

接收各桥址传感器上报的位移、应变与振动数据，按桥梁分段和采集周期归集，将分析批次结果推送至第三方评估平台。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","message":"发送排期"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01"}'
curl http://127.0.0.1:8000/api/dispatch/jobs
```

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒。重复投递相同编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

## 失败历史与重试交接

失败投递按「目标平台 + 批次编号 + 尝试序号」独立归档（`delivery_failures` 表），同编号批次在不同目标、不同尝试下不会串档：

```sh
# 登记失败（attempt 缺省时按同目标同批次自动递增）
curl -X POST http://127.0.0.1:8000/api/dispatch/failures -H 'Content-Type: application/json' \
  -d '{"target":"P6","batch":"B09","reason":"网关超时","reference":"JOB-1","failed_at":"2026-12-05T22:10:00"}'

# 按目标、批次、失败时刻窗口筛选未处理失败；cursor 键集翻页按失败时刻升序，可穿透任意深度历史
curl 'http://127.0.0.1:8000/api/dispatch/failures?target=P6&batch=B09&failed_after=2026-12-05T20:00:00&limit=50'
# 响应含 total 与 next_cursor，把 next_cursor 原样带回即可翻下一页；翻页期间新写入的失败不会跳过窗口内旧记录
```

把选中的失败记录转交重试队列，重复提交保持同一待办号；原投递已成功办结时返回 HTTP 409，不再产生补发：

```sh
curl -X POST http://127.0.0.1:8000/api/dispatch/failures/10/retry -H 'Content-Type: application/json' -d '{}'
```

名额按「目标平台 + 名额窗口」独立控制（默认窗口「今晚」）。名额不足时待办状态为 `排队`，占到名额为 `占额`；所有写操作在 `BEGIN IMMEDIATE` 事务内串行判定，并发申请结果明确：

```sh
# 设置 P6 今晚只剩 1 个可发名额
curl -X PUT http://127.0.0.1:8000/api/dispatch/retry-quota/P6 -H 'Content-Type: application/json' -d '{"quota_limit":1}'
# 接班人查名额面板：占额数/排队数/剩余名额，判断 B09 是否已占额
curl http://127.0.0.1:8000/api/dispatch/retry-quota/P6

# 重试队列按待办定位，交接单受理后凭 token 办结；各待办独立办结，其他目标名额不受影响
curl -X POST http://127.0.0.1:8000/api/dispatch/retry-tickets/1/accept -H 'Content-Type: application/json' -d '{"worker":"夜班甲"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/retry-tickets/1/complete -H 'Content-Type: application/json' -d '{"token":"<受理凭证>"}'
```

待办状态机：`占额` / `排队` →（受理）`办理中` →（凭证办结）`已办结`。
