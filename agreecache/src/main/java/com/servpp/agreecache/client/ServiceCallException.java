package com.servpp.agreecache.client;

public class ServiceCallException extends Exception {
    public ServiceCallException(String msg) {
        super(msg);
    }

    public ServiceCallException(Throwable cause) {
        super(cause);
    }
}
