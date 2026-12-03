package com.alibaba.datax.plugin.writer.oceanbasev10writer.task;

import java.util.List;
import java.util.Queue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.writer.oceanbasev10writer.Config;
import com.alibaba.datax.plugin.writer.oceanbasev10writer.ext.AbstractConnHolder;
import com.alibaba.datax.plugin.writer.oceanbasev10writer.ext.ServerConnectInfo;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public abstract class AbstractInsertTask implements Runnable {
    private static final Logger LOG = LoggerFactory.getLogger(AbstractInsertTask.class);
    protected final long taskId;
    protected ConcurrentTableWriterTask writerTask;
    protected ConcurrentTableWriterTask.ConcurrentTableWriter writer;
    protected Queue<List<Record>> queue;
    private final CountDownLatch stopped = new CountDownLatch(1);
    protected Configuration config;
    protected ServerConnectInfo connInfo;
    protected AbstractConnHolder connHolder;
    protected long totalCost = 0;
    protected long insertCount = 0;
    protected final boolean printCost;
    protected final long costBound;

    public AbstractInsertTask(final long taskId, Queue<List<Record>> recordsQueue, Configuration config, ServerConnectInfo connectInfo, ConcurrentTableWriterTask task, ConcurrentTableWriterTask.ConcurrentTableWriter writer) {
        this.taskId = taskId;
        this.queue = recordsQueue;
        this.config = config;
        this.connInfo = connectInfo;
        this.printCost = config.getBool(Config.PRINT_COST, Config.DEFAULT_PRINT_COST);
        this.costBound = config.getLong(Config.COST_BOUND, Config.DEFAULT_COST_BOUND);
        this.writer = writer;
        this.writerTask = task;
        initConnHolder();
    }

    public AbstractInsertTask(final long taskId, Queue<List<Record>> recordsQueue, Configuration config, ServerConnectInfo connectInfo) {
        this(taskId, recordsQueue, config, connectInfo, null, null);
    }

    protected abstract void initConnHolder();

    public void setWriterTask(ConcurrentTableWriterTask writerTask) {
        this.writerTask = writerTask;
    }

    public void setWriter(ConcurrentTableWriterTask.ConcurrentTableWriter writer) {
        this.writer = writer;
    }

    private boolean isStop() {
        return stopped.getCount() == 0;
    }

    public void setStop() {
        stopped.countDown();
    }

    public AbstractConnHolder getConnHolder() {
        return connHolder;
    }

    public void calStatistic(final long cost) {
        writer.increFinishCount();
        insertCount++;
        totalCost += cost;
        if (this.printCost && cost > this.costBound) {
            LOG.info("slow multi insert cost {}ms", cost);
        }
    }

    @Override
    public void run() {
        Thread.currentThread().setName(String.format("%d-insertTask-%d", taskId, Thread.currentThread().getId()));
        LOG.debug("Task {} start to execute...", taskId);
        try {
            while (!isStop()) {
                List<Record> records = pollBatch();
                if (records != null) {
                    // destroy() closes this worker's connection under the same lock.
                    synchronized (this) {
                        if (!isStop()) {
                            write(records);
                        }
                    }
                } else if (writerTask.isFinished()) {
                    writerTask.singalTaskFinish();
                    break;
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            writerTask.reportWorkerFailure(e);
        } catch (Throwable e) {
            if (!isStop()) {
                writerTask.reportWorkerFailure(e);
            }
        }
        LOG.debug("Thread exist...");
    }

    private List<Record> pollBatch() throws InterruptedException {
        if (queue instanceof BlockingQueue) {
            return ((BlockingQueue<List<Record>>) queue).poll(5, TimeUnit.MILLISECONDS);
        }
        List<Record> records = queue.poll();
        if (records == null) {
            TimeUnit.MILLISECONDS.sleep(5);
        }
        return records;
    }

    protected void checkRunning() {
        if (isStop()) {
            throw new CancellationException("OceanBase insert task stopped");
        }
    }

    protected void awaitRetry(long milliseconds) {
        try {
            if (stopped.await(milliseconds, TimeUnit.MILLISECONDS)) {
                checkRunning();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("OceanBase insert task interrupted", e);
        }
    }

    protected abstract void write(List<Record> records);

    public long getTotalCost() {
        return totalCost;
    }

    public long getInsertCount() {
        return insertCount;
    }

    public synchronized void destroy() {
        if (connHolder != null) {
            connHolder.destroy();
        }
    }
}
