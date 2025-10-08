package ru.chavkin.em.appendertest;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;


public class Main {
    public static final Logger logger = LogManager.getLogger(Main.class);

    public static void main(String[] args) {
        logger.info("Hello World");
        logger.debug("Debug message");
        logger.error("Error message");
        logger.warn("Warn message");
        logger.fatal("Fatal message");
    }
}
