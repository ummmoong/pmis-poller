package com.kdn.pmispoller.scheduler;

import com.kdn.pmispoller.service.PmisQueryService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class PmisScheduler {

    private static final Logger logger = LoggerFactory.getLogger(PmisScheduler.class);

    @Autowired
    private PmisQueryService pmisQueryService;

    @Value("${pmis.topic.org}")
    private String topicOrg;

    @Scheduled(fixedDelayString = "${pmis.poll.interval}")
    public void pollAll() {
        logger.info("===== PMIS 폴링 시작 =====");

        pmisQueryService.executeAndProduce("PMIS-PLANTNLTHAN.sql", topicOrg);
        pmisQueryService.executeAndProduce("PMIS-VHUNITDAY.sql", topicOrg);
        pmisQueryService.executeAndProduce("PMIS_SLDNM.sql", topicOrg);
        pmisQueryService.executeAndProduce("PMIS_CSNMD.sql", topicOrg);
        pmisQueryService.executeAndProduce("PMIS_VT2.sql", topicOrg);
        pmisQueryService.executeAndProduce("PMIS-TONG-DIEN-NANG-NHAN.sql", topicOrg);
        pmisQueryService.executeAndProduce("PMIS-NLDAUDOTON.sql", topicOrg);
        pmisQueryService.executeAndProduce("PMIS-ETDSXD-U1.sql", topicOrg);
        pmisQueryService.executeAndProduce("PMIS-ETDSXD-U2.sql", topicOrg);
        pmisQueryService.executeAndProduce("PMIS-NLTHANNHAP.sql", topicOrg);
        pmisQueryService.executeAndProduce("PMIS-NLTHANTONTC.sql", topicOrg);

        logger.info("===== PMIS 폴링 완료 =====");
    }
}
