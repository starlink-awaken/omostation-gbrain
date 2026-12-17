# gbrain 引导与使用手册

> Postgres 知识库 / RAG：实体抽取、类型化链接、混合检索与时间线。

## 这是什么

gbrain 把页面/文档写成一个**自连接的知识图**：实体抽取、类型化关系、混合检索、
结构化时间线与反链排序。它面向 Agent 的技能包（skillpack）让 Agent 直接读写知识。

## 安装

```bash
bun install
```

## 快速开始

```bash
bun run build
bun test
```

## 命令参考

| 命令 | 用途 |
|---|---|
| `gbrain` | 主 CLI |
| `bun run test` | 单元 / 端到端测试 |
| `bun test tests/e2e/` | 端到端（Playwright） |

## 示例

- [`../examples/gbrain_demo.sh`](../examples/gbrain_demo.sh)

## 延伸阅读

- [README.md](../README.md) · [docs/API.md](API.md)
