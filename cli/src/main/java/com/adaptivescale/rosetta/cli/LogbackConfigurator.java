package com.adaptivescale.rosetta.cli;

import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.joran.JoranConfigurator;
import ch.qos.logback.classic.spi.Configurator;
import ch.qos.logback.classic.spi.ConfiguratorRank;
import ch.qos.logback.core.joran.spi.JoranException;
import ch.qos.logback.core.spi.ContextAwareBase;

import java.net.URL;

/**
 * Gives the CLI its logging configuration (rosetta-logback.xml).
 *
 * This is done through Logback's own extension point and not through the
 * 'logback.configurationFile' system property, because a system property is seen by everything
 * in the process: JDBC drivers that carry a private copy of Logback pick it up as well and then
 * fail on a configuration that was never meant for them.
 */
@ConfiguratorRank(ConfiguratorRank.CUSTOM_NORMAL_PRIORITY)
public class LogbackConfigurator extends ContextAwareBase implements Configurator {

    static final String CONFIGURATION = "rosetta-logback.xml";

    @Override
    public ExecutionStatus configure(LoggerContext context) {
        ClassLoader loader = LogbackConfigurator.class.getClassLoader();
        // An explicit choice by the user, or the configuration of the tests, comes first.
        if (System.getProperty("logback.configurationFile") != null
                || loader.getResource("logback-test.xml") != null) {
            return ExecutionStatus.INVOKE_NEXT_IF_ANY;
        }
        URL configuration = loader.getResource(CONFIGURATION);
        if (configuration == null) {
            return ExecutionStatus.INVOKE_NEXT_IF_ANY;
        }
        try {
            JoranConfigurator configurator = new JoranConfigurator();
            configurator.setContext(context);
            configurator.doConfigure(configuration);
            return ExecutionStatus.DO_NOT_INVOKE_NEXT_IF_ANY;
        } catch (JoranException e) {
            addError("Could not read " + CONFIGURATION, e);
            return ExecutionStatus.INVOKE_NEXT_IF_ANY;
        }
    }
}
