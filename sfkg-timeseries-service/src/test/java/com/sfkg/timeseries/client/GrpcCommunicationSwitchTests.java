package com.sfkg.timeseries.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import com.sfkg.timeseries.common.DownstreamUnavailableException;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sfkg.timeseries.config.GrpcClientProperties;
import org.junit.jupiter.api.Test;

class GrpcCommunicationSwitchTests {

    @Test
    void disabledCoreCommunicationSkipsSyncAndRejectsQueries() {
        GrpcClientProperties properties = new GrpcClientProperties();
        properties.setCoreEnabled(false);
        TimeseriesCoreGrpcClient client = new TimeseriesCoreGrpcClient(
                properties, null, null, null, null, null, null, null);

        assertTrue(client.syncInstanceConfig(null).isSuccess());
        assertEquals("core communication disabled; operation skipped",
                client.syncInstanceConfig(null).getMessage());
        assertThrows(DownstreamUnavailableException.class, () -> client.queryHistoryData(null));
        assertThrows(DownstreamUnavailableException.class, () -> client.queryHistoryOverview(null));
        assertThrows(DownstreamUnavailableException.class, () -> client.queryWindowData(null));
    }

    @Test
    void disabledAnalysisCommunicationSkipsTaskSyncAndRejectsResults() {
        GrpcClientProperties properties = new GrpcClientProperties();
        properties.setAnalysisEnabled(false);
        AnomalyGrpcClient anomalyClient = new AnomalyGrpcClient(properties, null, null, null, null);
        ForecastGrpcClient forecastClient = new ForecastGrpcClient(properties, null, null, null, null);
        DecisionGrpcClient decisionClient = new DecisionGrpcClient(properties, null, null, null);

        assertTrue(anomalyClient.syncAnomalyTask(null).isSuccess());
        assertTrue(forecastClient.syncForecastTask(null).isSuccess());
        assertThrows(DownstreamUnavailableException.class, () -> anomalyClient.queryAnomalyResult(null));
        assertThrows(DownstreamUnavailableException.class, () -> forecastClient.queryForecastResult(null));
        assertThrows(DownstreamUnavailableException.class, () -> decisionClient.generateDiagnosisResult(null));
        assertThrows(DownstreamUnavailableException.class, () -> decisionClient.generateDecisionSuggestion(null));
    }
}
