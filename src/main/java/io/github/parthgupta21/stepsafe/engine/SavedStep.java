package io.github.parthgupta21.stepsafe.engine;

import tools.jackson.databind.JsonNode;

record SavedStep(int position, String name, boolean completed, int attempts, JsonNode result) {}
