package com.servpp.agreecache.api;

/** Lifecycle callbacks of an application embedding a client. */
public interface IApplicationListener {
    void onInitializing();

    void onStopping();
}
