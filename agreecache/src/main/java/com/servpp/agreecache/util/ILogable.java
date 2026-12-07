package com.servpp.agreecache.util;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public interface ILogable {
    default Logger getLogger() {
        return LoggerFactory.getLogger(this.getClass());
    }
}
