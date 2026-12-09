package com.sfkg.timeseries.config;

import com.sfkg.timeseries.grpc.server.AnomalyResultReceiverGrpcService;
import com.sfkg.timeseries.grpc.server.ConstraintResultReceiverGrpcService;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import jakarta.annotation.PreDestroy;
import java.io.IOException;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Configuration;

@Configuration
public class GrpcServerConfig {

    private static final Logger LOG = LoggerFactory.getLogger(GrpcServerConfig.class);

    private final AnomalyResultReceiverGrpcService anomalyResultReceiverService;
    private final ConstraintResultReceiverGrpcService constraintResultReceiverService;
    private final GrpcClientProperties grpcProperties;
    private final int grpcServerPort;
    private final int analysisReceiverPort;
    private Server server;
    private Server analysisServer;

    public GrpcServerConfig(
            AnomalyResultReceiverGrpcService anomalyResultReceiverService,
            ConstraintResultReceiverGrpcService constraintResultReceiverService,
            GrpcClientProperties grpcProperties,
            @Value("${timeseries.grpc.server-port:9105}") int grpcServerPort,
            @Value("${timeseries.grpc.analysis-receiver-port:9106}") int analysisReceiverPort) {
        this.anomalyResultReceiverService = anomalyResultReceiverService;
        this.constraintResultReceiverService = constraintResultReceiverService;
        this.grpcProperties = grpcProperties;
        this.grpcServerPort = grpcServerPort;
        this.analysisReceiverPort = analysisReceiverPort;
    }

    @jakarta.annotation.PostConstruct
    public void start() throws IOException {
        if (grpcProperties.isCoreEnabled()) {
            server = ServerBuilder.forPort(grpcServerPort)
                    .addService(constraintResultReceiverService)
                    .build()
                    .start();
            LOG.info("gRPC receiver server started on port {} (Constraint)", grpcServerPort);
        } else {
            LOG.info("Core gRPC communication disabled; constraint result receiver not started");
        }

        if (grpcProperties.isAnalysisEnabled()) {
            analysisServer = ServerBuilder.forPort(analysisReceiverPort)
                    .addService(anomalyResultReceiverService)
                    .build()
                    .start();
            LOG.info("gRPC analysis result receiver server started on port {}", analysisReceiverPort);
        } else {
            LOG.info("Analysis gRPC communication disabled; analysis result receiver not started");
        }

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            LOG.info("Shutting down gRPC servers...");
            stop();
        }));
    }

    @PreDestroy
    public void stop() {
        shutdownServer(server, "core-receiver");
        shutdownServer(analysisServer, "analysis-receiver");
    }

    private void shutdownServer(Server srv, String name) {
        if (srv != null) {
            try {
                srv.shutdown().awaitTermination(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                srv.shutdownNow();
            }
            LOG.info("gRPC {} server stopped", name);
        }
    }
}
