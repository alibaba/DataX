package com.alibaba.datax.plugin.reader.mysqlbinlogreader.schema;

/**
 * information_schema.COLUMNS 一行（业务列元数据）。可变仅因 DDL 跟踪按事件序增删改。
 * 运行期与 TABLE_MAP 类型码按序号对齐使用。
 */
public final class ColumnMeta {

    private String name;
    /** information_schema DATA_TYPE，小写（bigint/varchar/datetime...）。 */
    private String dataType;
    /** information_schema COLUMN_TYPE 原文（bigint(20) unsigned / decimal(10,2)...）。 */
    private String columnType;
    /** CHARACTER_SET_NAME，可 null（数值/二进制列）。 */
    private String charset;
    private boolean primaryKey;

    public ColumnMeta(String name, String dataType, String columnType, String charset, boolean primaryKey) {
        this.name = name;
        this.dataType = dataType == null ? "" : dataType.toLowerCase();
        this.columnType = columnType == null ? "" : columnType.toLowerCase();
        this.charset = charset;
        this.primaryKey = primaryKey;
    }

    public String getName() { return name; }
    public String getDataType() { return dataType; }
    public String getColumnType() { return columnType; }
    public String getCharset() { return charset; }
    public boolean isPrimaryKey() { return primaryKey; }

    public boolean isUnsigned() { return columnType.contains("unsigned"); }
    public boolean isBinary() { return columnType.contains("binary") && isCharFamily(); }

    private boolean isCharFamily() {
        return "char".equals(dataType) || "varchar".equals(dataType);
    }

    void rename(String newName) { this.name = newName; }
    void retype(String dataType, String columnType, String charset) {
        this.dataType = dataType == null ? "" : dataType.toLowerCase();
        this.columnType = columnType == null ? "" : columnType.toLowerCase();
        this.charset = charset;
    }

    @Override
    public String toString() {
        return name + " " + columnType;
    }
}