package com.convpack;

import com.convpack.definition.CvpEventHandlerDefinition;

public interface CvpEventHandler {
    //default functions

    default Boolean isDurable() {
        return false;
    }

    default int numberOfInstances()
    {
        return 1;
    }

    default int numberOfPartitions()
    {
        return 1;
    }

    //override functions
    CvpEventHandlerDefinition.HandlerType getHandlerType();

    String getSubject();

    CvpEventHandlerConfigBuilder getConfigBuilder();
}
