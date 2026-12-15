package io.atlas.platform.testkit;

import io.atlas.platform.contracts.ContractJson;
import io.atlas.platform.contracts.ExecutionCommand;
import io.atlas.platform.contracts.NativeExecutionAdapter.Disposition;
import io.atlas.platform.contracts.NativeObservationAdapter.Status;
import io.atlas.platform.contracts.WorkerRoute;
import java.io.IOException;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class SimulatedProviderTest {

    private final SimulatedProvider provider = new SimulatedProvider();

    @Test
    void separatesReceiptFromTerminalEvidenceAndPreservesIdentity() throws IOException {
        var request = request("succeed");
        request.validate(WorkerRoute.aws("glue", "GLUE_ETL_JOB"), "local:job-1");
        var receipt = provider.submit(request);
        assertEquals(Disposition.ACKNOWLEDGED, receipt.disposition());
        assertEquals(receipt.nativeId(), provider.submit(request).nativeId());

        var running = provider.observe(request, receipt.nativeId(), "SUBMITTED", false);
        assertEquals(Status.RUNNING, running.status());
        assertEquals(Status.SUCCEEDED, provider.observe(request, receipt.nativeId(), "RUNNING", false).status());
        assertEquals(Status.CANCELLED, provider.observe(request, receipt.nativeId(), "RUNNING", true).status());
    }

    @Test
    void distinguishesRejectionFromAnAmbiguousSubmission() throws IOException {
        assertEquals(Disposition.REJECTED, provider.submit(request("reject")).disposition());
        var ambiguous = provider.submit(request("uncertain"));
        assertEquals(Disposition.UNCERTAIN, ambiguous.disposition());
        assertNull(ambiguous.nativeId());
    }

    private static ExecutionCommand request(String scenario) throws IOException {
        var mapper = ContractJson.mapper();
        try (var bytes = SimulatedProviderTest.class.getResourceAsStream("/fixtures/execution-requested.v1.json")) {
            var fixture = (com.fasterxml.jackson.databind.node.ObjectNode) mapper.readTree(bytes);
            fixture.putObject("parameters").put("scenario", scenario);
            return mapper.treeToValue(fixture, ExecutionCommand.class);
        }
    }
}
