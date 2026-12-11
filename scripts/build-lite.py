#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""构建轻量版 release（datax-lite.tar.gz）。

背景：全量包 ~850 MB，其中 95% 以上是 Maven 三方 jar（去重后 ~718 MB），
自研 jar 只有 ~2.6 MB。多数用户只用极个别插件，没必要下载全量包。

轻量包只随包发：
  * 自研 jar（*-0.0.1-SNAPSHOT.jar，含各插件 jar 与 plugin-*-util）
  * git 内置驱动（*/src/main/libs/ 下的 system scope jar，Maven 仓库拉不到）
  * core 引擎 lib/（bootstrap 必需，先有引擎才能谈下载）
  * bin/conf/job/script、plugin.json、plugin_job_template.json
  * mvnw / mvnw.cmd / .mvn/（wrapper 已指向 aliyun 分发地址并钉 sha256）
  * license.txt / NOTICE
  * 每个插件的 deps-pom.xml（构建期生成，见下）

Maven 三方依赖不随包发。运行时 bin/datax.py 在启动 JVM 前按【插件粒度】
调 mvnw 拉取该插件的 libs/ 与 ext_libs/（多版本驱动候选）。

deps-pom.xml 的关键设计：
  1. com.alibaba.datax 从未发布到 Maven Central / aliyun，运行时解析
     自研 artifact 必然失败 —— 所以 deps-pom 里只有三方 GAV，自研 jar 随包发。
  2. 源码 pom 带 0.0.1-SNAPSHOT parent、${datax-project-version} 占位符、
     provided/test 依赖，脱离源码树解析不动，不能直接当运行时 pom。
  3. 清单【以全量包实际装配出的 libs 为准】（ground truth），逐个 jar 反查
     GAV（jar 内 META-INF/maven/.../pom.properties，或本地仓库文件名索引），
     以 maven-dependency-plugin `copy` 的 artifactItems 钉死 GAV + destFileName。
     不用 dependency:list 重新解析：maven-assembly-plugin 2.2-beta-5 与
     maven-dependency-plugin 的依赖仲裁结果不一致（实测 slf4j-log4j12 版本、
     commons-io 有无都不同），重新解析会漏 jar。BOM 方式保证轻量包拉取后
     与全量包 libs 逐文件名一致。
  4. 多版本驱动候选（*.candidate）同样以全量包实际 ext_libs 为准反查 GAV
     （模块 pom 里用了 ${mysql.driver.version} 等占位符，直接搬运会解析失败），
     仍按插件粒度一次性拉取，DriverLoader 运行时选用逻辑不变。

用法（在完整构建之后，无需额外 dependency:list）：
    mvn -B -DskipTests package assembly:assembly
    python3 scripts/build-lite.py [--version 3.0.3]

产物：target/datax-lite.tar.gz（+ .sha256），包根为 datax/，与全量包一致。
"""

import argparse
import collections
import hashlib
import os
import re
import shutil
import tarfile
import zipfile

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FULL_TREE = os.path.join(REPO_ROOT, 'target', 'datax', 'datax')
LITE_ROOT = os.path.join(REPO_ROOT, 'target', 'lite')
LITE_TREE = os.path.join(LITE_ROOT, 'datax')
M2_REPO = os.path.join(os.path.expanduser('~'), '.m2', 'repository')

OWN_JAR_SUFFIX = '-0.0.1-SNAPSHOT.jar'
CANDIDATE_SUFFIX = '.candidate'
DEPENDENCY_PLUGIN_VERSION = '3.7.0'


def parse_modules():
    text = open(os.path.join(REPO_ROOT, 'pom.xml'), encoding='utf-8').read()
    return re.findall(r'<module>([^<]+)</module>', text)


def plugin_identity(module):
    """从模块 assembly 描述符里取 plugin/<type>/<name>；非插件模块返回 None。"""
    desc = os.path.join(REPO_ROOT, module, 'src', 'main', 'assembly', 'package.xml')
    if not os.path.isfile(desc):
        return None
    text = open(desc, encoding='utf-8').read()
    m = re.search(r'<outputDirectory>plugin/(reader|writer)/([^/<]+)</outputDirectory>', text)
    return (m.group(1), m.group(2)) if m else None


def build_repo_index():
    """本地 Maven 仓库 filename -> (g, a, v, classifier) 索引。

    构建期所有三方 jar 都已解析进本地仓库，按文件名可唯一反查坐标
    （实测 3413 个三方 jar 全部唯一命中，零歧义）。
    """
    idx = collections.defaultdict(list)
    for dp, _, fns in os.walk(M2_REPO):
        for fn in fns:
            if not fn.endswith('.jar'):
                continue
            parts = os.path.relpath(os.path.join(dp, fn), M2_REPO).split(os.sep)
            if len(parts) < 4:
                continue
            a, v = parts[-3], parts[-2]
            g = '.'.join(parts[:-3])
            base = '%s-%s' % (a, v)
            clf = None
            if fn != base + '.jar' and fn.startswith(base + '-'):
                clf = fn[len(base) + 1:-4]
            idx[fn].append((g, a, v, clf))
    return idx


def jar_to_gav(path, idx, logical_fn=None):
    """jar -> (g, a, v, classifier)。pom.properties 优先，本地仓库索引兜底。

    logical_fn：用于文件名一致性校验与仓库索引的逻辑名。
    驱动候选文件以 .candidate 结尾，传入去掉后缀的 *.jar 名。
    """
    fn = logical_fn or os.path.basename(path)
    try:
        with zipfile.ZipFile(path) as z:
            pps = [n for n in z.namelist()
                   if n.startswith('META-INF/maven/') and n.endswith('pom.properties')]
            if pps:
                props = {}
                for line in z.read(pps[0]).decode('utf-8', 'replace').splitlines():
                    line = line.strip()
                    if line and not line.startswith('#') and '=' in line:
                        k, val = line.split('=', 1)
                        props[k.strip()] = val.strip()
                g, a, v = props.get('groupId'), props.get('artifactId'), props.get('version')
                if g and a and v:
                    base = '%s-%s' % (a, v)
                    if fn == base + '.jar':
                        return g, a, v, None
                    if fn.startswith(base + '-'):
                        return g, a, v, fn[len(base) + 1:-4]
    except Exception:
        pass
    hits = idx.get(fn, [])
    if len(hits) == 1:
        return hits[0]
    raise SystemExit('无法唯一确定 %s 的 Maven 坐标（命中 %d）；'
                     '请确认完整构建已把该 jar 解析进本地仓库' % (path, len(hits)))


def plugin_bom(plugin_dir, vendored, idx):
    """全量包该插件 libs 里的三方 jar -> artifactItems（钉死 GAV + 原文件名）。

    自研 jar 与 git 内置驱动随轻量包发，不进下载清单。
    """
    items = []
    libs = os.path.join(plugin_dir, 'libs')
    if not os.path.isdir(libs):
        return items
    for fn in sorted(os.listdir(libs)):
        if not fn.endswith('.jar'):
            continue
        if fn.endswith(OWN_JAR_SUFFIX) or fn in vendored:
            continue
        g, a, v, clf = jar_to_gav(os.path.join(libs, fn), idx)
        if g == 'com.alibaba.datax':
            continue
        items.append((g, a, v, clf, fn))
    return items


def plugin_candidates(plugin_dir, idx):
    """全量包该插件 ext_libs 里的多版本驱动候选（*.candidate）-> artifactItems。

    以实际装配出的文件为准反查 GAV（同 libs 的 BOM 思路）：模块 pom 里
    候选版本用了 ${mysql.driver.version} 等属性占位符，直接搬运会解析失败；
    从产物反查则免解析属性，且 destFileName 与全量包逐文件名一致。
    DriverLoader 运行时按 driverVersion 选用这些候选的逻辑不变。
    """
    items = []
    ext = os.path.join(plugin_dir, 'ext_libs')
    if not os.path.isdir(ext):
        return items
    for fn in sorted(os.listdir(ext)):
        if not fn.endswith(CANDIDATE_SUFFIX):
            continue
        logical = fn[:-len(CANDIDATE_SUFFIX)]  # *.jar
        g, a, v, clf = jar_to_gav(os.path.join(ext, fn), idx, logical)
        items.append((g, a, v, clf, fn))
    return items


def repo_repositories_xml():
    """根 pom 的 <repositories>/<pluginRepositories> 原样注入运行时 pom，
    保证运行时与构建期走同一组镜像（当前为 aliyun central/spring）。"""
    text = open(os.path.join(REPO_ROOT, 'pom.xml'), encoding='utf-8').read()
    chunks = []
    for tag in ('repositories', 'pluginRepositories'):
        m = re.search(r'<%s>.*?</%s>' % (tag, tag), text, re.S)
        if m:
            chunks.append(m.group(0))
    return '\n'.join(chunks)


def artifact_item_xml(g, a, v, clf, dest):
    parts = ['<artifactItem>',
             '<groupId>%s</groupId>' % g,
             '<artifactId>%s</artifactId>' % a,
             '<version>%s</version>' % v,
             '<type>jar</type>']
    if clf:
        parts.append('<classifier>%s</classifier>' % clf)
    parts.append('<destFileName>%s</destFileName>' % dest)
    parts.append('</artifactItem>')
    return ''.join(parts)


def generate_deps_pom(plugin_dir, plugin_name, bom, candidates, version, repos_xml):
    """生成插件运行时 deps-pom.xml（packaging=pom，无 parent，无自研依赖）。

    copy execution 绑到 generate-resources，按插件粒度一条命令拉齐：
      fetch-libs       -> libs/      （三方 jar，钉死 GAV + 原文件名）
      fetch-candidates -> ext_libs/  （多版本驱动候选，*.candidate）
    运行时：mvnw -B -f plugin/<type>/<name>/deps-pom.xml generate-resources
    """
    executions = []
    if bom:
        items = '\n'.join(artifact_item_xml(*d) for d in bom)
        executions.append('''                    <execution>
                        <id>fetch-libs</id>
                        <phase>generate-resources</phase>
                        <goals><goal>copy</goal></goals>
                        <configuration>
                            <outputDirectory>libs</outputDirectory>
                            <artifactItems>
%s
                            </artifactItems>
                        </configuration>
                    </execution>''' % items)
    if candidates:
        items = '\n'.join(artifact_item_xml(*c) for c in candidates)
        executions.append('''                    <execution>
                        <id>fetch-candidates</id>
                        <phase>generate-resources</phase>
                        <goals><goal>copy</goal></goals>
                        <configuration>
                            <outputDirectory>ext_libs</outputDirectory>
                            <artifactItems>
%s
                            </artifactItems>
                        </configuration>
                    </execution>''' % items)
    pom = '''<?xml version="1.0" encoding="UTF-8"?>
<!-- 构建期由 scripts/build-lite.py 生成，请勿手改。
     轻量版 release 运行时依赖清单：以全量包实际 libs 为准反查 GAV，
     版本与文件名与全量包完全一致。只含三方坐标，自研 jar 随包发。
     拉取命令（bin/datax.py 自动调用）：
       mvnw -B -f plugin/<type>/<name>/deps-pom.xml generate-resources -->
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 http://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>
    <groupId>com.alibaba.datax.lite</groupId>
    <artifactId>{name}-deps</artifactId>
    <version>{version}</version>
    <packaging>pom</packaging>
{repos}
    <build>
        <plugins>
            <plugin>
                <groupId>org.apache.maven.plugins</groupId>
                <artifactId>maven-dependency-plugin</artifactId>
                <version>{dplugin}</version>
                <executions>
{executions}
                </executions>
            </plugin>
        </plugins>
    </build>
</project>
'''.format(name=plugin_name, version=version, repos=repos_xml,
           dplugin=DEPENDENCY_PLUGIN_VERSION, executions='\n'.join(executions))
    with open(os.path.join(plugin_dir, 'deps-pom.xml'), 'w', encoding='utf-8') as f:
        f.write(pom)


def vendored_jar_names():
    """git 内置驱动（system scope，Maven 拉不到）：*/src/main/libs/*.jar。"""
    names = set()
    for module in parse_modules():
        libs = os.path.join(REPO_ROOT, module, 'src', 'main', 'libs')
        if os.path.isdir(libs):
            names.update(f for f in os.listdir(libs) if f.endswith('.jar'))
    return names


def keep_jar(relpath, filename, vendored):
    """轻量包保留哪些 jar：自研 / git 内置驱动 / core 引擎 lib。"""
    if filename.endswith(OWN_JAR_SUFFIX):
        return True
    if filename in vendored:
        return True
    if relpath.startswith('lib' + os.sep):
        return True
    return False


def assemble_lite(vendored):
    if os.path.isdir(LITE_ROOT):
        shutil.rmtree(LITE_ROOT)
    kept = dropped = 0
    for dp, _, fns in os.walk(FULL_TREE):
        rel = os.path.relpath(dp, FULL_TREE)
        for fn in fns:
            r = os.path.normpath(os.path.join(rel, fn))
            if fn.endswith(CANDIDATE_SUFFIX):
                dropped += 1  # 驱动候选运行时按插件拉取
                continue
            if fn.endswith('.jar') and not keep_jar(r, fn, vendored):
                dropped += 1
                continue
            dst = os.path.join(LITE_TREE, r)
            os.makedirs(os.path.dirname(dst), exist_ok=True)
            shutil.copy2(os.path.join(dp, fn), dst)
            kept += 1
    for fn in ('mvnw', 'mvnw.cmd', 'license.txt', 'NOTICE'):
        src = os.path.join(REPO_ROOT, fn)
        if os.path.isfile(src):
            shutil.copy2(src, os.path.join(LITE_TREE, fn))
            kept += 1
    shutil.copytree(os.path.join(REPO_ROOT, '.mvn'), os.path.join(LITE_TREE, '.mvn'))
    os.chmod(os.path.join(LITE_TREE, 'mvnw'), 0o755)
    return kept, dropped


def make_tarball():
    tar_path = os.path.join(REPO_ROOT, 'target', 'datax-lite.tar.gz')
    if os.path.exists(tar_path):
        os.remove(tar_path)
    with tarfile.open(tar_path, 'w:gz') as tf:
        tf.add(LITE_TREE, arcname='datax')
    digest = hashlib.sha256(open(tar_path, 'rb').read()).hexdigest()
    with open(tar_path + '.sha256', 'w') as f:
        f.write('%s  datax-lite.tar.gz\n' % digest)
    return tar_path, digest


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--version', default=None, help='对外版本号（默认读根 pom <datax.version>）')
    args = ap.parse_args()

    if not os.path.isdir(FULL_TREE):
        raise SystemExit('未找到 %s：请先 mvn -DskipTests package assembly:assembly' % FULL_TREE)

    version = args.version
    if not version:
        text = open(os.path.join(REPO_ROOT, 'pom.xml'), encoding='utf-8').read()
        m = re.search(r'<datax.version>([^<]+)</datax.version>', text)
        version = m.group(1) if m else '0.0.0'

    repos_xml = repo_repositories_xml()
    vendored = vendored_jar_names()
    idx = build_repo_index()

    # 先装配轻量树（只拷自研 jar / 内置驱动 / core lib / 资源），
    # 再把 deps-pom.xml 生成进轻量树——全量树保持原样，不被污染。
    kept, dropped = assemble_lite(vendored)

    manifests = total_items = 0
    for module in parse_modules():
        ident = plugin_identity(module)
        if not ident:
            continue
        ptype, pname = ident
        full_plugin_dir = os.path.join(FULL_TREE, 'plugin', ptype, pname)
        if not os.path.isdir(full_plugin_dir):
            raise SystemExit('插件目录缺失：%s（package.xml 漏收？）' % full_plugin_dir)
        bom = plugin_bom(full_plugin_dir, vendored, idx)
        candidates = plugin_candidates(full_plugin_dir, idx)
        if not bom and not candidates:
            continue  # streamreader/streamwriter 等零三方依赖：不需要下载
        lite_plugin_dir = os.path.join(LITE_TREE, 'plugin', ptype, pname)
        generate_deps_pom(lite_plugin_dir, pname, bom, candidates, version, repos_xml)
        manifests += 1
        total_items += len(bom) + len(candidates)

    tar_path, digest = make_tarball()
    size = os.path.getsize(tar_path)
    print('轻量包：%s' % tar_path)
    print('  大小：%.1f MB（sha256 %s）' % (size / 1e6, digest[:16]))
    print('  随包文件：%d（含 %d 个 deps-pom），运行时下载 jar：%d（去重前）' % (kept + manifests, manifests, dropped))
    print('  生成 deps-pom.xml：%d 个插件，清单条目 %d' % (manifests, total_items))


if __name__ == '__main__':
    main()