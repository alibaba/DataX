package com.alibaba.datax.core.boot;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;

/** 收到 INT/QUIT/TERM（2/3/15）时退 143；反射调 sun.misc.Signal，拿不到就用 JVM 默认处理。 */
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
            // 没有 sun.misc.Signal：保持 JVM 默认行为
        }
    }
}