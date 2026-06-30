package com.kdn.pmispoller.scheduler;

import com.kdn.pmispoller.service.PmisQueryService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.Resource;
import org.springframework.core.io.support.PathMatchingResourcePatternResolver;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.Arrays;
import java.util.Comparator;

@Component
public class PmisScheduler {

    private static final Logger logger = LoggerFactory.getLogger(PmisScheduler.class);

    @Autowired
    private PmisQueryService pmisQueryService;

    @Value("${pmis.topic.org}")
    private String topicOrg;

    @Scheduled(fixedDelayString = "${pmis.poll.interval}")
    public void pollAll() {
        logger.info("===== PMIS polling start =====");

        try {
            PathMatchingResourcePatternResolver resolver = new PathMatchingResourcePatternResolver();
            Resource[] resources = resolver.getResources("classpath:sql/*.sql");
            Arrays.sort(resources, Comparator.comparing(Resource::getFilename));

            for (Resource resource : resources) {
                String filename = resource.getFilename();
                pmisQueryService.executeAndProduce(filename, topicOrg);
            }
        } catch (Exception e) {
            logger.error("SQL file scan error: {}", e.getMessage(), e);
        }

        logger.info("===== PMIS polling done =====");
    }
}
