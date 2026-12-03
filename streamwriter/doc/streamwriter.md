# DataX streamwriter 插件文档

> 该插件源码位于 `streamwriter/`，是框架自带的**测试用**输出插件，不写入任何外部存储。

## 1 快速介绍

streamwriter 把收到的记录直接打印到标准输出，或写入本地文件。主要用于：

- 快速验证某个 reader 能否正常读到数据
- 排查字段类型、列顺序、分隔符问题
- 编写集成测试

## 2 功能说明

### 2.1 配置样例

**打印到控制台**

```json
{
  "job": {
    "content": [
      {
        "reader": {
          "name": "mysqlreader",
          "parameter": {
            "username": "root",
            "password": "******",
            "column": ["id", "name"],
            "connection": [
              { "jdbcUrl": ["jdbc:mysql://127.0.0.1:3306/test"], "table": ["t_user"] }
            ]
          }
        },
        "writer": {
          "name": "streamwriter",
          "parameter": { "print": true }
        }
      }
    ]
  }
}
```

**写入本地文件**

```json
{
  "writer": {
    "name": "streamwriter",
    "parameter": {
      "path": "/tmp/datax-out",
      "fileName": "result.txt",
      "fieldDelimiter": ",",
      "print": false
    }
  }
}
```

### 2.2 参数说明

| 配置 | 说明 | 是否必须 | 默认值 |
|------|------|----------|--------|
| `print` | 是否打印到标准输出 | 否 | `true` |
| `path` | 输出目录，需已存在且可写 | `print=false` 时必填 | - |
| `fileName` | 输出文件名 | `path` 有值时必填 | - |
| `fieldDelimiter` | 字段分隔符 | 否 | `\t` |
| `recordNumBeforeSleep` | 每写入多少条后暂停一次，用于模拟慢消费 | 否 | - |
| `sleepTime` | 每次暂停的毫秒数 | 否 | - |

### 2.3 约束限制

- `path` 必须是**已存在的目录**，插件不会递归创建。
- 同一 `path` + `fileName` 会被覆盖，不要指望追加。
- 生产环境请勿使用本插件作为 writer。
