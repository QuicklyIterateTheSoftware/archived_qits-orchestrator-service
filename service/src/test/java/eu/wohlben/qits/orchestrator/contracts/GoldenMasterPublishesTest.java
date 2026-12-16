package eu.wohlben.qits.orchestrator.contracts;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * The shape of the golden-master index's {@code publishes} (qits-3410): no key where a call
 * published nothing, the sorted distinct names where it did, and the committed index saying so up
 * front with {@code "publishesRecorded": true}; the executor worker's step events are never named.
 */
class GoldenMasterPublishesTest {

  private static final ObjectMapper JSON = new ObjectMapper();

  @Test
  void anOperationThatPublishedNothingHasNoPublishesKey() {
    ObjectNode operation = JsonNodeFactory.instance.objectNode();
    GoldenMasterRecordingTest.putPublishes(operation, List.of());
    assertFalse(operation.has("publishes"));
  }

  @Test
  void publishesAreTheSortedDistinctNames() {
    ObjectNode operation = JsonNodeFactory.instance.objectNode();
    GoldenMasterRecordingTest.putPublishes(
        operation, List.of("ProcessRunChanged", "OtherEvent", "ProcessRunChanged"));
    assertEquals("[\"OtherEvent\",\"ProcessRunChanged\"]", operation.get("publishes").toString());
  }

  @Test
  void theWorkersStepEventsAreNeverNamed() {
    ObjectNode operation = JsonNodeFactory.instance.objectNode();
    GoldenMasterRecordingTest.putPublishes(
        operation, List.of("ProcessRunStepChanged", "ProcessRunChanged"));
    assertEquals("[\"ProcessRunChanged\"]", operation.get("publishes").toString());
    ObjectNode stepsOnly = JsonNodeFactory.instance.objectNode();
    GoldenMasterRecordingTest.putPublishes(stepsOnly, List.of("ProcessRunStepChanged"));
    assertFalse(stepsOnly.has("publishes"));
  }

  @Test
  void theCommittedIndexSaysPublishesAreRecordedAndEveryListIsSortedAndNonEmpty()
      throws Exception {
    JsonNode index =
        JSON.readTree(
            GoldenFiles.repositoryRoot().resolve("golden-masters").resolve("index.json").toFile());
    List<String> keys = new ArrayList<>();
    index.fieldNames().forEachRemaining(keys::add);
    assertEquals(List.of("formatVersion", "provider", "publishesRecorded", "states"), keys);
    assertTrue(index.get("publishesRecorded").booleanValue());
    for (JsonNode state : index.get("states")) {
      for (JsonNode operation : state.get("operations")) {
        if (!operation.has("publishes")) {
          continue;
        }
        String where = state.get("slug").asText() + "/" + operation.get("operationId").asText();
        JsonNode publishes = operation.get("publishes");
        assertTrue(publishes.isArray() && !publishes.isEmpty(), where + ": empty publishes");
        List<String> names = new ArrayList<>();
        publishes.forEach(
            name -> {
              assertTrue(name.isTextual() && !name.asText().isBlank(), where + ": " + name);
              names.add(name.asText());
            });
        assertEquals(names.stream().distinct().sorted().toList(), names, where);
      }
    }
  }
}
