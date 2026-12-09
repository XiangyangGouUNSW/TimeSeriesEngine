package com.sfkg.timeseries.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sfkg.timeseries.config.GrpcClientProperties;
import org.junit.jupiter.api.Test;

class GrpcCommunicationSwitchTests {

    @Test
    void disabledCoreCommunicationSkipsSyncAndReturnsEmptyQueries() {
        GrpcClientProperties properties = new GrpcClientProperties();
        properties.setCoreEnabled(false);
        TimeseriesCoreGrpcClient client = new TimeseriesCoreGrpcClient(
                properties, null, null, null, null, null, null, null);

        assertTrue(client.syncInstanceConfig(null).isSuccess());
        assertEquals("core communication disabled; operation skipped",
                client.syncInstanceConfig(null).getMessage());
        assertNotNull(client.queryHistoryData(null));
        assertTrue(client.queryHistoryOverview(null).isEmpty());
        assertTrue(client.queryWindowData(null).isEmpty());
    }

    @Test
    void disabledAnalysisCommunicationSkipsTaskSyncAndReturnsEmptyResults() {
        GrpcClientProperties properties = new GrpcClientProperties();
        properties.setAnalysisEnabled(false);
        AnomalyGrpcClient anomalyClient = new AnomalyGrpcClient(properties, null, null, null, null);
        ForecastGrpcClient forecastClient = new ForecastGrpcClient(properties, null, null, null, null);
        DecisionGrpcClient decisionClient = new DecisionGrpcClient(properties, null, null, null);

        assertTrue(anomalyClient.syncAnomalyTask(null).isSuccess());
        assertTrue(forecastClient.syncForecastTask(null).isSuccess());
        assertNotNull(anomalyClient.queryAnomalyResult(null));
        assertNotNull(forecastClient.queryForecastResult(null));
        assertNotNull(decisionClient.generateDiagnosisResult(null));
        assertNotNull(decisionClient.generateDecisionSuggestion(null));
    }
}
