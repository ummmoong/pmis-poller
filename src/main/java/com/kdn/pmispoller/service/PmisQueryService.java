package com.kdn.pmispoller.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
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
import java.text.SimpleDateFormat;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

@Service
public class PmisQueryService {

    private static final Logger logger = LoggerFactory.getLogger(PmisQueryService.class);

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    private final ObjectMapper objectMapper;
    private final Properties tagMapping = new Properties();

    public PmisQueryService() {
        objectMapper = new ObjectMapper();
        objectMapper.disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

        try {
            ClassPathResource resource = new ClassPathResource("config/tag-mapping.properties");
            try (InputStreamReader reader = new InputStreamReader(resource.getInputStream(), StandardCharsets.UTF_8)) {
                tagMapping.load(reader);
            }
            logger.info("태그 매핑 로드 완료: {}개", tagMapping.size());
        } catch (Exception e) {
            logger.error("태그 매핑 로드 실패: {}", e.getMessage(), e);
        }
    }

    public void executeAndProduce(String sqlFile, String topic) {
        try {
            String sql = readSqlFile(sqlFile);
            List<Map<String, Object>> rows = jdbcTemplate.queryForList(sql);
            logger.info("[{}] 조회 결과: {}건", sqlFile, rows.size());

            // 매핑 조회용 prefix (확장자 제거)
            String sqlKey = sqlFile.replace(".sql", "");
            int messageCount = 0;

            for (Map<String, Object> row : rows) {
                if ("PMIS_VT2.sql".equals(sqlFile)) {
                    messageCount += produceVt2Row(row, topic);
                } else {
                    messageCount += produceStandardRow(row, sqlKey, sqlFile, topic);
                }
            }

            logger.info("[{}] Kafka produce 완료: {} -> {}건", sqlFile, topic, messageCount);

        } catch (Exception e) {
            logger.error("[{}] 실행 오류: {}", sqlFile, e.getMessage(), e);
        }
    }

    // VT2 전용: TimeStamp→OriTime, tagname→org_tag, value→Val
    private int produceVt2Row(Map<String, Object> row, String topic) throws Exception {
        Object tsValue = row.get("TimeStamp");
        Object tagnameValue = row.get("tagname");
        Object valValue = row.get("value");

        if (tagnameValue == null || valValue == null) return 0;

        String oriTime = null;
        if (tsValue instanceof Date) {
            oriTime = new SimpleDateFormat("yyyyMMddHHmmss.SSS").format((Date) tsValue);
        } else if (tsValue != null) {
            oriTime = tsValue.toString();
        }

        Map<String, Object> message = new LinkedHashMap<>();
        message.put("OriTime", oriTime);
        message.put("ColTime", oriTime);
        message.put("Qual", "GOOD");
        message.put("org_tag", tagnameValue.toString());
        message.put("Val", valValue.toString());

        kafkaTemplate.send(topic, tagnameValue.toString(), objectMapper.writeValueAsString(message));
        return 1;
    }

    // 일반 SQL: DAY→OriTime, 컬럼명→매핑→org_tag
    private int produceStandardRow(Map<String, Object> row, String sqlKey, String sqlFile, String topic) throws Exception {
        String oriTime = null;
        Object dayValue = row.get("DAY");
        if (dayValue instanceof Date) {
            oriTime = new SimpleDateFormat("yyyyMMddHHmmss.SSS").format((Date) dayValue);
        } else if (dayValue != null) {
            oriTime = dayValue.toString();
        }

        int count = 0;
        for (Map.Entry<String, Object> entry : row.entrySet()) {
            String colName = entry.getKey();

            if ("DAY".equalsIgnoreCase(colName)) continue;

            String mappingKey = sqlKey + "." + colName;
            String piTag = tagMapping.getProperty(mappingKey);
            if (piTag == null) {
                logger.debug("[{}] 매핑 없음, skip: {}", sqlFile, mappingKey);
                continue;
            }

            Object value = entry.getValue();
            String strVal;
            if (value instanceof Date) {
                strVal = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format((Date) value);
            } else if (value == null) {
                strVal = null;
            } else {
                strVal = value.toString();
            }

            Map<String, Object> message = new LinkedHashMap<>();
            message.put("OriTime", oriTime);
            message.put("ColTime", oriTime);
            message.put("Qual", "GOOD");
            message.put("org_tag", piTag);
            message.put("Val", strVal);

            kafkaTemplate.send(topic, piTag, objectMapper.writeValueAsString(message));
            count++;
        }
        return count;
    }

    private String readSqlFile(String fileName) throws Exception {
        ClassPathResource resource = new ClassPathResource("sql/" + fileName);
        try (Reader reader = new InputStreamReader(resource.getInputStream(), StandardCharsets.UTF_8)) {
            return FileCopyUtils.copyToString(reader);
        }
    }
}
