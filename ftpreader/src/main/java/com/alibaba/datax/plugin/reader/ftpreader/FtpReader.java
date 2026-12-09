package com.alibaba.datax.plugin.reader.ftpreader;

import java.io.InputStream;
import java.util.ArrayList;
import java.util.Map;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;

import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.plugin.RecordSender;
import com.alibaba.datax.common.spi.Reader;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.common.util.DriverLoader;
import com.alibaba.datax.plugin.unstructuredstorage.reader.UnstructuredStorageReaderUtil;

public class FtpReader extends Reader {
	public static class Job extends Reader.Job {
		private static final Logger LOG = LoggerFactory.getLogger(Job.class);

		private Configuration originConfig = null;

		private List<String> path = null;

		private HashSet<String> sourceFiles;

		// ftp链接参数
		private String protocol;
		private String host;
		private int port;
		private String username;
		private String password;
		private String privateKey;
		private String keyPassword;
		private int timeout;
		private String connectPattern;
		private int maxTraversalLevel;

		private FtpHelper ftpHelper = null;

		@Override
		public void init() {
			this.originConfig = this.getPluginJobConf();
			DriverLoader.loadDriver(this.originConfig, "ftp", "reader");
			this.sourceFiles = new HashSet<String>();

			this.validateParameter();
			UnstructuredStorageReaderUtil.validateParameter(this.originConfig);
			UnstructuredStorageReaderUtil.validateCsvReaderConfig(this.originConfig);
			
			Map<String, Object> extendParams = new HashMap<String, Object>();
			extendParams.put(Key.PRIVATEKEY, privateKey);
			extendParams.put(Key.KEYPASSWORD, keyPassword);
			if ("sftp".equals(protocol)) {
				//sftp协议
				this.port = originConfig.getInt(Key.PORT, Constant.DEFAULT_SFTP_PORT);
				this.ftpHelper = new SftpHelper();
			} else if ("ftp".equals(protocol)) {
				// ftp 协议
				this.port = originConfig.getInt(Key.PORT, Constant.DEFAULT_FTP_PORT);
				this.ftpHelper = new StandardFtpHelper();
			}		
			ftpHelper.loginFtpServer(host, username, password, port, timeout, connectPattern, extendParams);

		}

		private void validateParameter() {
			//todo 常量
			this.protocol = this.originConfig.getNecessaryValue(Key.PROTOCOL, FtpReaderErrorCode.REQUIRED_VALUE);
			boolean ptrotocolTag = "ftp".equals(this.protocol) || "sftp".equals(this.protocol);
			if (!ptrotocolTag) {
				throw DataXException.asDataXException(FtpReaderErrorCode.ILLEGAL_VALUE,
						String.format("仅支持 ftp和sftp 传输协议 , 不支持您配置的传输协议: [%s]", protocol));
			}
			this.host = this.originConfig.getNecessaryValue(Key.HOST, FtpReaderErrorCode.REQUIRED_VALUE);
			this.username = this.originConfig.getNecessaryValue(Key.USERNAME, FtpReaderErrorCode.REQUIRED_VALUE);
			this.password = this.originConfig.getString(Key.PASSWORD);
			this.privateKey = this.originConfig.getString(Key.PRIVATEKEY);
			this.keyPassword = this.originConfig.getString(Key.KEYPASSWORD);
			if (StringUtils.isBlank(this.password) && StringUtils.isBlank(this.privateKey)) {
				throw DataXException.asDataXException(FtpReaderErrorCode.REQUIRED_VALUE, "密码和私钥路径至少需配置一项");
			}
			// privateKey/keyPassword 仅在 sftp 协议下生效: ftp 协议走 FTPClient.login, 无法使用私钥认证
			if ("ftp".equals(this.protocol) && StringUtils.isNotBlank(this.privateKey)) {
				if (StringUtils.isBlank(this.password)) {
					throw DataXException.asDataXException(FtpReaderErrorCode.ILLEGAL_VALUE,
							"ftp 协议不支持 privateKey 私钥认证, 请配置 password, 或改用 sftp 协议");
				}
				LOG.warn("ftp 协议不支持 privateKey 私钥认证, 已忽略 privateKey/keyPassword 配置, 本次使用 password 认证");
				this.privateKey = null;
				this.keyPassword = null;
			}
			if (StringUtils.isNotBlank(this.keyPassword) && StringUtils.isBlank(this.privateKey)) {
				LOG.warn("配置了 keyPassword 但未配置 privateKey, keyPassword 已忽略");
				this.keyPassword = null;
			}
			this.timeout = originConfig.getInt(Key.TIMEOUT, Constant.DEFAULT_TIMEOUT);
			this.maxTraversalLevel = originConfig.getInt(Key.MAXTRAVERSALLEVEL, Constant.DEFAULT_MAX_TRAVERSAL_LEVEL);
			
			// only support connect pattern
			this.connectPattern = this.originConfig.getUnnecessaryValue(Key.CONNECTPATTERN, Constant.DEFAULT_FTP_CONNECT_PATTERN, null);
			boolean connectPatternTag = "PORT".equals(connectPattern) || "PASV".equals(connectPattern);
			if (!connectPatternTag) {
				throw DataXException.asDataXException(FtpReaderErrorCode.ILLEGAL_VALUE,
						String.format("不支持您配置的ftp传输模式: [%s]", connectPattern));
			}else{
				this.originConfig.set(Key.CONNECTPATTERN, connectPattern);
			}

			//path check
			String pathInString = this.originConfig.getNecessaryValue(Key.PATH, FtpReaderErrorCode.REQUIRED_VALUE);
			if (!pathInString.startsWith("[") && !pathInString.endsWith("]")) {
				path = new ArrayList<String>();
				path.add(pathInString);
			} else {
				path = this.originConfig.getList(Key.PATH, String.class);
				if (null == path || path.size() == 0) {
					throw DataXException.asDataXException(FtpReaderErrorCode.REQUIRED_VALUE, "您需要指定待读取的源目录或文件");
				}
				for (String eachPath : path) {
					if(!eachPath.startsWith("/")){
						String message = String.format("请检查参数path:[%s],需要配置为绝对路径", eachPath);
						LOG.error(message);
						throw DataXException.asDataXException(FtpReaderErrorCode.ILLEGAL_VALUE, message);
					}
				}	
			}		

		}

		@Override
		public void prepare() {
			LOG.debug("prepare() begin...");
			
			this.sourceFiles = ftpHelper.getAllFiles(path, 0, maxTraversalLevel);
			
			LOG.info(String.format("您即将读取的文件数为: [%s]", this.sourceFiles.size()));
		}

		@Override
		public void post() {
		}

		@Override
		public void destroy() {
		    try {
                this.ftpHelper.logoutFtpServer();
            } catch (Exception e) {
                String message = String.format(
                        "关闭与ftp服务器连接失败: [%s] host=%s, username=%s, port=%s",
                        e.getMessage(), host, username, port);
                LOG.error(message, e);
            }
		}

		// warn: 如果源目录为空会报错，拖空目录意图=>空文件显示指定此意图
		@Override
		public List<Configuration> split(int adviceNumber) {
			LOG.debug("split() begin...");
			List<Configuration> readerSplitConfigs = new ArrayList<Configuration>();

			// warn:每个slice拖且仅拖一个文件,
			// int splitNumber = adviceNumber;
			int splitNumber = this.sourceFiles.size();
			if (0 == splitNumber) {
				throw DataXException.asDataXException(FtpReaderErrorCode.EMPTY_DIR_EXCEPTION,
						String.format("未能找到待读取的文件,请确认您的配置项path: %s", this.originConfig.getString(Key.PATH)));
			}

			List<List<String>> splitedSourceFiles = this.splitSourceFiles(new ArrayList(this.sourceFiles), splitNumber);
			for (List<String> files : splitedSourceFiles) {
				Configuration splitedConfig = this.originConfig.clone();
				splitedConfig.set(Constant.SOURCE_FILES, files);
				readerSplitConfigs.add(splitedConfig);
			}
			LOG.debug("split() ok and end...");
			return readerSplitConfigs;
		}

		private <T> List<List<T>> splitSourceFiles(final List<T> sourceList, int adviceNumber) {
			List<List<T>> splitedList = new ArrayList<List<T>>();
			int averageLength = sourceList.size() / adviceNumber;
			averageLength = averageLength == 0 ? 1 : averageLength;

			for (int begin = 0, end = 0; begin < sourceList.size(); begin = end) {
				end = begin + averageLength;
				if (end > sourceList.size()) {
					end = sourceList.size();
				}
				splitedList.add(sourceList.subList(begin, end));
			}
			return splitedList;
		}

	}

	public static class Task extends Reader.Task {
		private static Logger LOG = LoggerFactory.getLogger(Task.class);

		private String host;
		private int port;
		private String username;
		private String password;
		private String privateKey;
		private String keyPassword;
		private String protocol;
		private int timeout;
		private String connectPattern;

		private Configuration readerSliceConfig;
		private List<String> sourceFiles;

		private FtpHelper ftpHelper = null;

		@Override
		public void init() {//连接重试
			/* for ftp connection */
			this.readerSliceConfig = this.getPluginJobConf();
			DriverLoader.loadDriver(this.readerSliceConfig, "ftp", "reader");
			this.host = readerSliceConfig.getString(Key.HOST);
			this.protocol = readerSliceConfig.getString(Key.PROTOCOL);
			this.username = readerSliceConfig.getString(Key.USERNAME);
			this.password = readerSliceConfig.getString(Key.PASSWORD);
			this.privateKey = readerSliceConfig.getString(Key.PRIVATEKEY);
			this.keyPassword = readerSliceConfig.getString(Key.KEYPASSWORD);
			this.timeout = readerSliceConfig.getInt(Key.TIMEOUT, Constant.DEFAULT_TIMEOUT);

			this.sourceFiles = this.readerSliceConfig.getList(Constant.SOURCE_FILES, String.class);

			Map<String, Object> extendParams = new HashMap<String, Object>();
			extendParams.put(Key.PRIVATEKEY, privateKey);
			extendParams.put(Key.KEYPASSWORD, keyPassword);
			if ("sftp".equals(protocol)) {
				//sftp协议
				this.port = readerSliceConfig.getInt(Key.PORT, Constant.DEFAULT_SFTP_PORT);
				this.ftpHelper = new SftpHelper();
			} else if ("ftp".equals(protocol)) {
				// ftp 协议
				this.port = readerSliceConfig.getInt(Key.PORT, Constant.DEFAULT_FTP_PORT);
				this.connectPattern = readerSliceConfig.getString(Key.CONNECTPATTERN, Constant.DEFAULT_FTP_CONNECT_PATTERN);// 默认为被动模式
				this.ftpHelper = new StandardFtpHelper();
			}	
			ftpHelper.loginFtpServer(host, username, password, port, timeout, connectPattern, extendParams);

		}

		@Override
		public void prepare() {

		}

		@Override
		public void post() {

		}

		@Override
		public void destroy() {
			try {
                this.ftpHelper.logoutFtpServer();
            } catch (Exception e) {
                String message = String.format(
                        "关闭与ftp服务器连接失败: [%s] host=%s, username=%s, port=%s",
                        e.getMessage(), host, username, port);
                LOG.error(message, e);
            }
		}

		@Override
		public void startRead(RecordSender recordSender) {
			LOG.debug("start read source files...");
			for (String fileName : this.sourceFiles) {
				LOG.info(String.format("reading file : [%s]", fileName));
				InputStream inputStream = null;
				
				inputStream = ftpHelper.getInputStream(fileName);
	
				UnstructuredStorageReaderUtil.readFromStream(inputStream, fileName, this.readerSliceConfig,
						recordSender, this.getTaskPluginCollector());
				recordSender.flush();
			}

			LOG.debug("end read source files...");
		}

	}
}
