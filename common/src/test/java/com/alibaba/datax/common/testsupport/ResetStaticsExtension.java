package com.alibaba.datax.common.testsupport;

import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * JUnit5 扩展：每个用例前快照、用例后还原指定类的可变静态字段（随 datax-common 的 test-jar 发布）。
 *
 * <p>DataX 的 RDBMS 工具类大量使用可变静态字段传递状态
 * （如 {@code SingleTableSplitUtil.DATABASE_TYPE}、writer 的
 * {@code OriginalConfPretreatmentUtil.DATABASE_TYPE}、{@code CommonRdbmsWriter.Task}
 * 的 SQL 模板等）。同一 JVM 里先后跑多个用例时，前一个用例写入的静态值会污染后一个；
 * 本扩展与 surefire {@code reuseForks=false} 按类隔离互为补充。</p>
 *
 * <p>用法（优先用 Class 形式，编译期安全）：</p>
 * <pre>
 *   &#64;RegisterExtension
 *   static ResetStaticsExtension reset = ResetStaticsExtension.of(
 *           SingleTableSplitUtil.class,
 *           com.alibaba.datax.plugin.rdbms.writer.util.OriginalConfPretreatmentUtil.class);
 * </pre>
 *
 * <p>也支持类名字符串（便于多个模块共用同一份清单、容忍部分类不在 classpath），
 * 但类名不存在时只能打警告而非编译失败，请优先用 Class 形式。</p>
 *
 * <p>只处理非 final 的静态字段，且是<b>浅还原</b>：只还原字段引用本身，
 * 不还原可变对象内部状态（用例若原地修改 map 内容而非重新赋值，需自行清理）。
 * 静态状态是全局的，本扩展<b>不兼容 JUnit 并行执行</b>（仓库 surefire 默认串行，满足前提）。</p>
 */
public final class ResetStaticsExtension implements BeforeEachCallback, AfterEachCallback {

    private final List<String> classNames;
    private final Map<Field, Object> snapshot = new LinkedHashMap<Field, Object>();

    private ResetStaticsExtension(List<String> classNames) {
        this.classNames = classNames;
    }

    /**
     * Class 形式（推荐）：重命名/删除目标类时编译期即报错，不会静默失效。
     */
    public static ResetStaticsExtension of(Class<?>... classes) {
        List<String> names = new ArrayList<String>(classes.length);
        for (Class<?> clazz : classes) {
            names.add(clazz.getName());
        }
        return new ResetStaticsExtension(names);
    }

    /**
     * 类名字符串形式：classpath 上不存在的类打警告后跳过（便于多模块共用清单），
     * 但拼写错误同样只会警告——单模块内请优先用 {@link #of(Class...)}。
     */
    public static ResetStaticsExtension of(String... classNames) {
        List<String> names = new ArrayList<String>(classNames.length);
        for (String name : classNames) {
            names.add(name);
        }
        return new ResetStaticsExtension(names);
    }

    @Override
    public void beforeEach(ExtensionContext context) throws Exception {
        snapshot.clear();
        for (Field field : mutableStaticFields()) {
            field.setAccessible(true);
            snapshot.put(field, field.get(null));
        }
    }

    @Override
    public void afterEach(ExtensionContext context) throws Exception {
        try {
            for (Map.Entry<Field, Object> entry : snapshot.entrySet()) {
                entry.getKey().set(null, entry.getValue());
            }
        } finally {
            snapshot.clear();
        }
    }

    private List<Field> mutableStaticFields() {
        List<Field> fields = new ArrayList<Field>();
        for (String className : classNames) {
            Class<?> clazz;
            try {
                clazz = Class.forName(className);
            } catch (ClassNotFoundException e) {
                // 模块没引该依赖：跳过以便多模块共用清单；但拼写错误也走这里，
                // 留一行警告避免隔离保护静默失效
                System.err.println("[ResetStaticsExtension] 类不在 classpath，跳过静态字段还原: " + className);
                continue;
            }
            for (Field field : clazz.getDeclaredFields()) {
                int modifiers = field.getModifiers();
                if (Modifier.isStatic(modifiers) && !Modifier.isFinal(modifiers)) {
                    fields.add(field);
                }
            }
        }
        return fields;
    }
}