package com.kdn.pmispoller.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.util.FileCopyUtils;

import java.io.InputStreamReader;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

@Service
public class PmisQueryService {

    private static final Logger logger = LoggerFactory.getLogger(PmisQueryService.class);

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    private final ObjectMapper objectMapper = new ObjectMapper();

    public void executeAndProduce(String sqlFile, String topic) {
        try {
            // SQL 파일 읽기
            String sql = readSqlFile(sqlFile);

            // 쿼리 실행
            List<Map<String, Object>> rows = jdbcTemplate.queryForList(sql);
            logger.info("[{}] 조회 결과: {}건", sqlFile, rows.size());

            // 행마다 JSON으로 Kafka produce
            for (Map<String, Object> row : rows) {
                String json = objectMapper.writeValueAsString(row);
                kafkaTemplate.send(topic, json);
            }

            logger.info("[{}] Kafka produce 완료: {} -> {}건", sqlFile, topic, rows.size());

        } catch (Exception e) {
            logger.error("[{}] 실행 오류: {}", sqlFile, e.getMessage(), e);
        }
    }

    private String readSqlFile(String fileName) throws Exception {
        ClassPathResource resource = new ClassPathResource("sql/" + fileName);
        try (Reader reader = new InputStreamReader(resource.getInputStream(), StandardCharsets.UTF_8)) {
            return FileCopyUtils.copyToString(reader);
        }
    }
}
