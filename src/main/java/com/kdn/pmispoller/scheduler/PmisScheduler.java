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

    @Value("${pmis.topic.plantnlthan}")
    private String topicPlantNlThan;

    @Value("${pmis.topic.vhunitday}")
    private String topicVhUnitDay;

    @Value("${pmis.topic.sldnm}")
    private String topicSldnm;

    @Value("${pmis.topic.csnmd}")
    private String topicCsnmd;

    @Value("${pmis.topic.vt2}")
    private String topicVt2;

    @Value("${pmis.topic.tong-dien-nang-nhan}")
    private String topicTongDienNangNhan;

    @Value("${pmis.topic.nldaudoton}")
    private String topicNlDauDoTon;

    @Value("${pmis.topic.etdsxd-u1}")
    private String topicEtdSxdU1;

    @Value("${pmis.topic.etdsxd-u2}")
    private String topicEtdSxdU2;

    @Value("${pmis.topic.nlthannhap}")
    private String topicNlThanNhap;

    @Value("${pmis.topic.nlthantontc}")
    private String topicNlThanTonTc;

    @Scheduled(fixedDelayString = "${pmis.poll.interval}")
    public void pollAll() {
        logger.info("===== PMIS 폴링 시작 =====");

        pmisQueryService.executeAndProduce("PMIS-PLANTNLTHAN.sql", topicPlantNlThan);
        pmisQueryService.executeAndProduce("PMIS-VHUNITDAY.sql", topicVhUnitDay);
        pmisQueryService.executeAndProduce("PMIS_SLDNM.sql", topicSldnm);
        pmisQueryService.executeAndProduce("PMIS_CSNMD.sql", topicCsnmd);
        pmisQueryService.executeAndProduce("PMIS_VT2.sql", topicVt2);
        pmisQueryService.executeAndProduce("PMIS-TONG-DIEN-NANG-NHAN.sql", topicTongDienNangNhan);
        pmisQueryService.executeAndProduce("PMIS-NLDAUDOTON.sql", topicNlDauDoTon);
        pmisQueryService.executeAndProduce("PMIS-ETDSXD-U1.sql", topicEtdSxdU1);
        pmisQueryService.executeAndProduce("PMIS-ETDSXD-U2.sql", topicEtdSxdU2);
        pmisQueryService.executeAndProduce("PMIS-NLTHANNHAP.sql", topicNlThanNhap);
        pmisQueryService.executeAndProduce("PMIS-NLTHANTONTC.sql", topicNlThanTonTc);

        logger.info("===== PMIS 폴링 완료 =====");
    }
}
