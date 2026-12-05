# 打包一致性检查报告 · v1.0

本次使用固定审查报告和已有 MDS V1.2 开发包中的实际文件，未重新克隆 Hub 或执行真实账户操作。

| 检查 | 结果 |
|---|---|
| 原始审查 Markdown/HTML、MDS 三份参考契约 | 字节级一致 |
| H01–H15 / T01–T16 / J01–J24 / F01–F22 | ID覆盖静态检查通过 |
| 五类接入门禁 | 引用覆盖通过；实际门禁均 UNVERIFIED |
| YAML | 解析通过；Reliable 与真实探测默认关闭，历史并发1 |
| 合成 Legacy / Reliable JSON | 解析及序号、UTC秒、OHLCV、watermark、revision 示例检查通过 |
| JSON Schema draft 2020-12 | schema 与6个 Reliable 示例帧验证通过 |
| Markdown fenced code blocks | 成对检查通过 |
| ZIP | 打包后进行 CRC 与逐文件字节比对 |

未执行 Go 测试、Race Detector、真实 Hub / MDS 联调、实际账户权限探测或性能测试；所有整改任务与接入门禁仍待执行。协议 URI、epoch 切换关闭策略、首帧 sequence 和 snapshot 行包装为拟议选择，需 R0 双方确认。配置参数为保守测试起点，不是已验证供应商额度。

复核：`python3 scripts/validate_package.py`（基本检查使用标准库；若有 jsonschema 则执行 schema 验证）。
