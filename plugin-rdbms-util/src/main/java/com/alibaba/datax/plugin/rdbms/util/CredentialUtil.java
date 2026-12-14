package com.alibaba.datax.plugin.rdbms.util;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.util.Configuration;
import org.apache.commons.lang3.StringUtils;

import java.util.List;

/**
 * connection 级 username/password 的统一校验与物化。
 *
 * <p>语义（二选一、两键配套，无回退）：
 * <ol>
 * <li>外层 parameter 配了一对 username/password → 所有 connection 内不得再配（混用报错）；</li>
 * <li>外层没配 → 每个 connection 必须成对配齐（缺配报错，不回退外层）；</li>
 * <li>任何一层只配 username 或只配 password（含空白值）→ 报错；</li>
 * <li>两处都没配 → 沿用必填口径报错。</li>
 * </ol>
 *
 * <p>校验通过后把生效账号<b>物化</b>回写每个 {@code connection[i].username/password}，
 * 此后全链路只读物化值；切分扁平化处用 {@link #promote} 把两键提升到 slice 根。
 *
 * <p>幂等：物化会回写 connection[i]，重入时「外层与所有 connection 值完全一致」视为
 * 已物化的外层形态放行；值不一致才是真混用。
 *
 * <p>报错与日志只含位置（parameter 根 / connection[i]）与 username，不含 password。
 */
public final class CredentialUtil {

    public static final String USERNAME = "username";
    public static final String PASSWORD = "password";
    public static final String CONN_MARK = "connection";

    private CredentialUtil() {
    }

    /**
     * 只校验已配置凭据的合法性，不物化、不强制必填。
     *
     * <p>供无鉴权插件（sqlite/duckdb）在补占位账号<b>之前</b>调用：
     * 两处都没配时直接放行（由插件补占位）；已配置的部分按二选一/配套规则校验，
     * 拦下「只配一个键/混用/空白」的非法形态。占位账号两键成套补在根节点，
     * 最后由公共预处理的 {@link #validateAndMaterialize} 完成校验与物化。
     */
    public static void validate(Configuration originalConfig) {
        boolean rootHas = originalConfig.get(USERNAME) != null || originalConfig.get(PASSWORD) != null;
        boolean connHas = false;
        List<Object> conns = originalConfig.getList(CONN_MARK, Object.class);
        if (conns != null) {
            for (Object conn : conns) {
                Configuration connConf = Configuration.from(conn.toString());
                if (connConf.get(USERNAME) != null || connConf.get(PASSWORD) != null) {
                    connHas = true;
                    break;
                }
            }
        }
        if (!rootHas && !connHas) {
            // 无鉴权场景：两处都未配，交给插件补占位
            return;
        }
        doValidate(originalConfig, false);
    }

    /**
     * 校验二选一/配套规则，并把生效账号物化到每个 connection[i]。幂等：重复调用无副作用。
     *
     * <p>注意调用时机：无鉴权插件（sqlite/duckdb）须先用 {@link #validate} 拦非法形态、
     * 再补占位账号，否则补出来的根级占位会把 connection 级新形态误判成混用。
     */
    public static void validateAndMaterialize(Configuration originalConfig) {
        doValidate(originalConfig, true);
    }

    private static void doValidate(Configuration originalConfig, boolean materialize) {
        boolean rootHasUsername = originalConfig.get(USERNAME) != null;
        boolean rootHasPassword = originalConfig.get(PASSWORD) != null;
        String rootUsername = originalConfig.getString(USERNAME);
        String rootPassword = originalConfig.getString(PASSWORD);

        if (rootHasUsername || rootHasPassword) {
            // 外层形态：两键必须配套且非空白
            if (!rootHasUsername || !rootHasPassword) {
                throw DataXException.asDataXException(DBUtilErrorCode.REQUIRED_VALUE,
                        "您提供配置文件有误. parameter 外层的 username 与 password 必须成对配置，不允许只配置其中一个. 请检查您的配置并作出修改.");
            }
            if (StringUtils.isBlank(rootUsername) || StringUtils.isBlank(rootPassword)) {
                throw DataXException.asDataXException(DBUtilErrorCode.REQUIRED_VALUE,
                        "您提供配置文件有误. parameter 外层的 username/password 不允许为空或者留白. 请检查您的配置并作出修改.");
            }
        }

        List<Object> conns = originalConfig.getList(CONN_MARK, Object.class);
        if (conns == null || conns.isEmpty()) {
            // connection 缺失由后续预处理按现有口径报错；这里只兜底两处都没配的情况
            if (!rootHasUsername && !rootHasPassword) {
                throw missingBoth();
            }
            return;
        }

        // 二选一按「用户原始配置」判：物化会回写 connection[i]，重入时若外层与所有 conn 值一致，
        // 视为已物化的外层形态（幂等）；不一致才是真混用
        boolean allConnsMatchRoot = rootHasUsername;
        if (rootHasUsername) {
            for (Object conn : conns) {
                Configuration connConf = Configuration.from(conn.toString());
                if (!rootUsername.equals(connConf.getString(USERNAME))
                        || !rootPassword.equals(connConf.getString(PASSWORD))) {
                    allConnsMatchRoot = false;
                    break;
                }
            }
        }

        for (int i = 0; i < conns.size(); i++) {
            Configuration connConf = Configuration.from(conns.get(i).toString());
            boolean connHasUsername = connConf.get(USERNAME) != null;
            boolean connHasPassword = connConf.get(PASSWORD) != null;
            String connUsername = connConf.getString(USERNAME);
            String connPassword = connConf.getString(PASSWORD);

            String effectiveUsername;
            String effectivePassword;
            if (rootHasUsername && !allConnsMatchRoot) {
                // 外层已配且 conn 值与外层不同：connection 内不得再配（二选一，不静默忽略）
                if (connHasUsername || connHasPassword) {
                    throw DataXException.asDataXException(DBUtilErrorCode.CONF_ERROR, String.format(
                            "您提供配置文件有误. parameter 外层已配置 username/password，connection[%d] 内不允许再配置（两种方式二选一，不可混用）. 请移除其中一处后重试.", i));
                }
                effectiveUsername = rootUsername;
                effectivePassword = rootPassword;
            } else if (rootHasUsername) {
                // 已物化的外层形态（重入）：直接用外层值
                effectiveUsername = rootUsername;
                effectivePassword = rootPassword;
            } else {
                // 外层未配：每个 connection 必须成对配齐
                if (!connHasUsername && !connHasPassword) {
                    throw DataXException.asDataXException(DBUtilErrorCode.REQUIRED_VALUE, String.format(
                            "您提供配置文件有误. parameter 外层未配置 username/password 时，connection[%d] 内必须成对配置 username 与 password. 请检查您的配置并作出修改.", i));
                }
                if (!connHasUsername || !connHasPassword) {
                    throw DataXException.asDataXException(DBUtilErrorCode.REQUIRED_VALUE, String.format(
                            "您提供配置文件有误. connection[%d] 内的 username 与 password 必须成对配置，不允许只配置其中一个. 请检查您的配置并作出修改.", i));
                }
                if (StringUtils.isBlank(connUsername) || StringUtils.isBlank(connPassword)) {
                    throw DataXException.asDataXException(DBUtilErrorCode.REQUIRED_VALUE, String.format(
                            "您提供配置文件有误. connection[%d] 内的 username/password 不允许为空或者留白. 请检查您的配置并作出修改.", i));
                }
                effectiveUsername = connUsername;
                effectivePassword = connPassword;
            }

            // 物化：回写 connection[i]，后续选地址/探列/切分/preCheck 全部读这里
            if (materialize) {
                originalConfig.set(String.format("%s[%d].%s", CONN_MARK, i, USERNAME), effectiveUsername);
                originalConfig.set(String.format("%s[%d].%s", CONN_MARK, i, PASSWORD), effectivePassword);
            }
        }
    }

    /**
     * 切分扁平化（提取 jdbcUrl、移除 connection）时，把该 connection 的物化账号提升到 slice 根，
     * 使 Task.init / SingleTableSplitUtil / Job.post 等读根代码拿到正确账号。
     */
    public static void promote(Configuration sliceConfig, Configuration connConf) {
        String username = connConf.getString(USERNAME);
        String password = connConf.getString(PASSWORD);
        if (username != null) {
            sliceConfig.set(USERNAME, username);
        }
        if (password != null) {
            sliceConfig.set(PASSWORD, password);
        }
    }

    private static DataXException missingBoth() {
        return DataXException.asDataXException(DBUtilErrorCode.REQUIRED_VALUE,
                "您提供配置文件有误，[username]与[password]是必填参数：可在 parameter 外层配置一对，或在每个 connection 内各配置一对（二选一，须成对），不允许为空或者留白.");
    }
}