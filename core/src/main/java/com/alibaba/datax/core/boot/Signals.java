package com.alibaba.datax.core.boot;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;

/**
 * 信号收尾，对齐 datax.py 的 register_signal / suicide：收到 2/3/15 打印提示并退 143。
 *
 * <p>单进程后没有子进程可杀，Engine 就是本进程，所以直接 halt(143)。
 * 用反射调 sun.misc.Signal（jdk.unsupported，JDK 8~21 都在），避免编译期依赖内部 API；
 * 拿不到就沿用 JVM 默认行为（SIGINT 130 / SIGTERM 143），不影响作业。
 *
 * <p>Windows 不注册，与 py 一致。
 */
final class Signals {

    private Signals() {
    }

    static void install() {
        if (Platform.isWindows()) {
            return;
        }
        register("INT", 2);
        register("QUIT", 3);
        register("TERM", 15);
    }

    private static void register(String name, final int number) {
        try {
            Class<?> signalClass = Class.forName("sun.misc.Signal");
            Class<?> handlerClass = Class.forName("sun.misc.SignalHandler");
            Object signal = signalClass.getConstructor(String.class).newInstance(name);
            Object handler = Proxy.newProxyInstance(
                    Signals.class.getClassLoader(),
                    new Class<?>[]{handlerClass},
                    new InvocationHandler() {
                        @Override
                        public Object invoke(Object proxy, Method method, Object[] args) {
                            if (!"handle".equals(method.getName())) {
                                return null;
                            }
                            System.err.println("[Error] DataX receive unexpected signal "
                                    + number + ", starts to suicide.");
                            System.err.println("DataX Process was killed ! you did ?");
                            System.err.flush();
                            Runtime.getRuntime().halt(ExitCode.KILL);
                            return null;
                        }
                    });
            signalClass.getMethod("handle", signalClass, handlerClass).invoke(null, signal, handler);
        } catch (Throwable unavailable) {
            // 没有 sun.misc.Signal（或被安全管理器挡住）：保持 JVM 默认行为
        }
    }
}