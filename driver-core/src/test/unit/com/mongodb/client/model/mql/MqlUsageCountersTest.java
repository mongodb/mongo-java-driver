/*
 * Copyright 2008-present MongoDB, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.mongodb.client.model.mql;

import com.mongodb.MongoClientSettings;
import com.mongodb.client.model.Accumulators;
import com.mongodb.client.model.Aggregates;
import com.mongodb.client.model.Field;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Projections;
import com.mongodb.client.model.Updates;
import com.mongodb.client.model.Variable;
import com.mongodb.client.model.WindowOutputFields;
import com.mongodb.internal.telemetry.TelemetryCodecRegistry;
import com.mongodb.internal.telemetry.TelemetryStore;
import org.bson.Document;
import org.bson.UuidRepresentation;
import org.bson.codecs.configuration.CodecRegistry;
import org.bson.conversions.Bson;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import static com.mongodb.client.model.Filters.eq;
import static com.mongodb.client.model.mql.MqlValues.current;
import static com.mongodb.client.model.mql.MqlValues.of;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The counts of the typed MQL API. Each user-invoked MQL method counts 1 in {@code queryBuilders} and 1 in {@code mqlBuilders}, per place
 * of use. {@code current()} counts 1. A literal, such as {@code of(5)}, counts 0. A compound helper counts 1, whatever its generated tree.
 * A {@code Filters} node counts 1 in {@code queryBuilders} only.
 * <p>
 * The traces in the comments count the user calls. {@code C} is {@code current()}. {@code G(f)} is a {@code getXxx(f)} call.
 * {@code E2} is {@code current().getInteger("a").gte(of(5))}: three calls, {@code current}, {@code getInteger} and {@code gte}.
 * {@code E3} is {@code current().getInteger("a").add(of(1)).gte(of(5))}: four calls.
 */
public class MqlUsageCountersTest {

    private TelemetryStore store;
    private CodecRegistry registry;

    @BeforeEach
    public void setUp() {
        store = TelemetryStore.create();
        registry = TelemetryCodecRegistry.forClient(MongoClientSettings.getDefaultCodecRegistry(), UuidRepresentation.JAVA_LEGACY, store);
    }

    @Test
    public void m1FilterExpressionCountsItsCallsAndTheFilter() {
        // Filters.expr: 1 queryBuilders. E3 has 4 calls. Total queryBuilders 5, mqlBuilders 4.
        assertCounts(render(Filters.expr(e3())), 5, 4);
    }

    @Test
    public void m2AddFieldsStageCountsTheExpressionCalls() {
        // E2 has 3 calls. No Filters node. Total 3, 3.
        assertCounts(render(Aggregates.addFields(new Field<>("x", e2()))), 3, 3);
    }

    @Test
    public void m3SetStageCountsTheExpressionCalls() {
        // E2 has 3 calls. Total 3, 3.
        assertCounts(render(Aggregates.set(new Field<>("x", e2()))), 3, 3);
    }

    @Test
    public void m4ComputedProjectionCountsTheExpressionCalls() {
        // E2 has 3 calls. Total 3, 3.
        assertCounts(render(Projections.computed("x", e2())), 3, 3);
    }

    @Test
    public void m5GroupStageCountsTheIdAndTheAccumulatorExpression() {
        // id: C and G(k) = 2 calls. sum renders E2 = 3 calls. The Accumulators call is not an MQL call. Total 5, 5.
        assertCounts(render(Aggregates.group(current().getString("k"), Accumulators.sum("t", e2()))), 5, 5);
    }

    @Test
    public void m6SetWindowFieldsStageCountsTheExpressionCalls() {
        // partitionBy: C and G(k) = 2 calls. The window sum renders E2 = 3 calls. Total 5, 5.
        assertCounts(render(Aggregates.setWindowFields(current().getString("k"), null,
                WindowOutputFields.sum("s", e2(), null))), 5, 5);
    }

    @Test
    public void m7ReplaceWithStageCountsTheReceiverChain() {
        // C and G(d) = 2 calls. Total 2, 2.
        assertCounts(render(Aggregates.replaceWith(current().getDocument("d"))), 2, 2);
    }

    @Test
    public void m8BucketStageCountsTheGroupByExpression() {
        // groupBy renders E2 = 3 calls. The boundaries are plain numbers. Total 3, 3.
        assertCounts(render(Aggregates.bucket(e2(), List.of(0, 10))), 3, 3);
    }

    @Test
    public void m8BucketAutoStageCountsTheGroupByExpression() {
        // groupBy renders E2 = 3 calls. Total 3, 3.
        assertCounts(render(Aggregates.bucketAuto(e2(), 2)), 3, 3);
    }

    @Test
    public void m8SortByCountStageCountsTheExpression() {
        // The filter renders E2 = 3 calls. Total 3, 3.
        assertCounts(render(Aggregates.sortByCount(e2())), 3, 3);
    }

    @Test
    public void m8GraphLookupStartWithCountsTheExpression() {
        // startWith renders E2 = 3 calls. Total 3, 3.
        assertCounts(render(Aggregates.graphLookup("from", e2(), "a", "b", "as")), 3, 3);
    }

    @Test
    public void m8LookupLetCountsTheVariableExpression() {
        // The let variable renders E2 = 3 calls. The pipeline is empty. Total 3, 3.
        assertCounts(render(Aggregates.lookup("from", List.of(new Variable<>("v", e2())), List.<Bson>of(), "as")), 3, 3);
    }

    @Test
    public void m9UpdateSetCountsTheExpressionCalls() {
        // E2 has 3 calls. Total 3, 3.
        assertCounts(render(Updates.set("x", e2())), 3, 3);
    }

    @Test
    public void m10SharedSubtreeCountsEachPlaceOfUse() {
        // x = C and G(a): 2 calls. add(x, x) counts its own call (1), and x counts in each place (2 + 2).
        // Total of add = 5. Filters.expr adds 1 queryBuilders. Total 6, 5.
        MqlInteger x = current().getInteger("a");
        assertCounts(render(Filters.expr(x.add(x))), 6, 5);
    }

    @Test
    public void m11ParseIntegerCountsOnceAndItsGeneratedTreeNothing() {
        // C, G(s), parseInteger and gte are 4 user calls. The $toLong and $convert nodes of parseInteger add 0.
        // Filters.expr adds 1 queryBuilders. Total 5, 4.
        assertCounts(render(Filters.expr(current().getString("s").parseInteger().gte(of(1)))), 5, 4);
    }

    @Test
    public void m12ReceiverChainCountsEachCall() {
        // C, G(d), G(a) and gte are 4 user calls. Filters.expr adds 1. Total 5, 4.
        assertCounts(render(Filters.expr(current().getDocument("d").getInteger("a").gte(of(1)))), 5, 4);
    }

    @Test
    public void m13RawExprDocumentCountsItsCallsAfterTheUnwrap() {
        // E2 has 3 calls. The raw $expr is not a Filters node. Total 3, 3.
        assertCounts(renderRawDocument(new Document("$expr", e2())), 3, 3);
    }

    @Test
    public void m14RawExprInsideARawAndCountsItsCallsAfterTheUnwrap() {
        // E2 has 3 calls. Total 3, 3.
        assertCounts(renderRawDocument(new Document("$and", List.of(new Document("$expr", e2())))), 3, 3);
    }

    @Test
    public void m15BuilderInsideAnMqlLiteralCountsAsAFilterAndTheCall() {
        // Filters.expr: 1 queryBuilders. The eq inside the literal: 1 queryBuilders. getBoolean: 1 call in both.
        // The literal of(document) adds 0. Total queryBuilders 3, mqlBuilders 1.
        assertCounts(render(Filters.expr(of(eq("a", 1)).getBoolean("x"))), 3, 1);
    }

    @Test
    public void m16TheDefaultRegistryCountsNothing() {
        Filters.expr(e2()).toBsonDocument(Document.class, MongoClientSettings.getDefaultCodecRegistry());
        assertTrue(store.drain().isEmpty());
    }

    @Test
    public void m17FilterAndMqlExpressionCountSeparately() {
        // and, eq and expr: 3 Filters nodes. E2 has 3 calls. Total queryBuilders 6, mqlBuilders 3. The difference is 3.
        Map<String, Long> deltas = render(Filters.and(eq("a", 1), Filters.expr(e2())));
        assertCounts(deltas, 6, 3);
        assertEquals(3L, deltas.get("queryBuilders") - deltas.get("mqlBuilders"));
    }

    @Test
    public void m18GetBooleanWithAnOtherValueCountsOnce() {
        // C and getBoolean("f", other): 2 calls. The literal other adds 0. Filters.expr adds 1. Total 3, 2.
        assertCounts(render(Filters.expr(current().getBoolean("f", of(true)))), 3, 2);
    }

    @Test
    public void m19GetIntegerWithAnOtherValueCountsOnce() {
        // C and getInteger("a", other): 2 calls. The switch tree of the helper adds 0. Filters.expr adds 1. Total 3, 2.
        assertCounts(render(Filters.expr(current().getInteger("a", of(0)))), 3, 2);
    }

    @Test
    public void m20TheWorkedExampleCountsThreeCalls() {
        // C, getInteger("price", 0) and gt are 3 calls. The literals 0 and 100 add 0. Total 3, 3.
        assertCounts(render(Projections.computed("x", current().getInteger("price", of(0)).gt(of(100)))), 3, 3);
    }

    @Test
    public void m21ALiteralOnlyExpressionCountsNothing() {
        // of(5) is a literal. Total 0, 0.
        assertCounts(render(Projections.computed("x", of(5))), 0, 0);
    }

    @Test
    public void m22TheSameNodeInTwoPlacesCountsOncePerPlace() {
        // x = C and G(a): 2 calls. It renders in two fields. Total 4, 4.
        MqlInteger x = current().getInteger("a");
        assertCounts(render(Aggregates.addFields(new Field<>("p", x), new Field<>("q", x))), 4, 4);
    }

    @Test
    public void m23FilterExpressionWithALiteralOnlyCountsOnlyTheFilter() {
        // Filters.expr: 1 queryBuilders. The literal adds 0. Total 1, 0.
        assertCounts(render(Filters.expr(of(true))), 1, 0);
    }

    @Test
    public void m24IsIntegerOrCountsOnce() {
        // C, G(a) and isIntegerOr: 3 calls. The switch tree of the helper adds 0. Total 3, 3.
        assertCounts(render(Projections.computed("x", current().getInteger("a").isIntegerOr(of(0)))), 3, 3);
    }

    @Test
    public void m25IsNumberOrCountsOnce() {
        // C, G(a) and isNumberOr: 3 calls. Total 3, 3.
        assertCounts(render(Projections.computed("x", current().getNumber("a").isNumberOr(of(0.5)))), 3, 3);
    }

    @Test
    public void m26IsBooleanOrCountsOnce() {
        // C, G(a) and isBooleanOr: 3 calls. Total 3, 3.
        assertCounts(render(Projections.computed("x", current().getBoolean("a").isBooleanOr(of(true)))), 3, 3);
    }

    @Test
    public void m27IsStringOrCountsOnce() {
        // C, G(a) and isStringOr: 3 calls. Total 3, 3.
        assertCounts(render(Projections.computed("x", current().getString("a").isStringOr(of("x")))), 3, 3);
    }

    @Test
    public void m28IsDateOrCountsOnce() {
        // C, G(a) and isDateOr: 3 calls. The $in test of the helper adds 0. Total 3, 3.
        assertCounts(render(Projections.computed("x", current().getDate("a").isDateOr(of(Instant.EPOCH)))), 3, 3);
    }

    @Test
    public void m29GetDateWithAnOtherValueCountsOnce() {
        // C and getDate("a", other): 2 calls. Total 2, 2.
        assertCounts(render(Projections.computed("x", current().getDate("a", of(Instant.EPOCH)))), 2, 2);
    }

    @Test
    public void m30GetNumberWithAnOtherValueCountsOnce() {
        // C and getNumber("a", other): 2 calls. Total 2, 2.
        assertCounts(render(Projections.computed("x", current().getNumber("a", of(0.5)))), 2, 2);
    }

    @Test
    public void m31GetStringWithAnOtherValueCountsOnce() {
        // C and getString("a", other): 2 calls. Total 2, 2.
        assertCounts(render(Projections.computed("x", current().getString("a", of("x")))), 2, 2);
    }

    @Test
    public void m32GetDocumentWithAnOtherValueCountsOnce() {
        // C and getDocument("a", other): 2 calls. The literal other adds 0. Total 2, 2.
        assertCounts(render(Projections.computed("x", current().getDocument("a", of(new Document())))), 2, 2);
    }

    @Test
    public void m33GetArrayWithAnOtherValueCountsOnce() {
        // C and getArray("a", other): 2 calls. The literal array adds 0. Total 2, 2.
        assertCounts(render(Projections.computed("x", current().<MqlInteger>getArray("a",
                MqlValues.ofIntegerArray(1, 2)))), 2, 2);
    }

    @Test
    public void m34GetMapWithAnOtherValueCountsOnce() {
        // C and getMap("a", other): 2 calls. The literal map adds 0. Total 2, 2.
        assertCounts(render(Projections.computed("x", current().<MqlInteger>getMap("a", MqlValues.ofMap()))), 2, 2);
    }

    @Test
    public void m35IsArrayOrIsMapOrAndIsDocumentOrCountOnce() {
        // Each projection: C, G(a) and one helper = 3 calls. The literal operands add 0.
        assertCounts(render(Projections.computed("x", current().<MqlInteger>getArray("a")
                .isArrayOr(MqlValues.ofIntegerArray(1)))), 3, 3);
        assertCounts(render(Projections.computed("x", current().<MqlInteger>getMap("a").isMapOr(MqlValues.ofMap()))), 3, 3);
        assertCounts(render(Projections.computed("x", current().getDocument("a").isDocumentOr(of(new Document())))), 3, 3);
    }

    @Test
    public void m36HasFieldCountsOnce() {
        // C and hasField: 2 calls. The get and the $ne of the helper add 0. Total 2, 2.
        assertCounts(render(Projections.computed("x", current().hasField("a"))), 2, 2);
    }

    @Test
    public void m37LambdaOfMapCountsOnlyTheMapCall() {
        // C and getArray: 2 calls. map: 1 call. The add in the lambda body runs at render, so it is not counted. Total 3, 3.
        assertCounts(render(Projections.computed("x", current().<MqlInteger>getArray("a")
                .map(v -> v.add(of(1))))), 3, 3);
    }

    @Test
    public void m38LambdaOfFilterCountsOnlyTheFilterCall() {
        // C and getArray: 2 calls. filter: 1 call. The gt in the lambda body runs at render, so it is not counted. Total 3, 3.
        assertCounts(render(Projections.computed("x", current().<MqlInteger>getArray("a")
                .filter(v -> v.gt(of(0))))), 3, 3);
    }

    @Test
    public void m39LambdaOfAnyAndAllAndSumCountOnlyTheAggregateCall() {
        // Each projection: C and getArray (2 calls) and the aggregate (1 call). The lambda body is not counted. Total 3, 3 each.
        assertCounts(render(Projections.computed("x", current().<MqlInteger>getArray("a").any(v -> v.gt(of(0))))), 3, 3);
        assertCounts(render(Projections.computed("x", current().<MqlInteger>getArray("a").all(v -> v.gt(of(0))))), 3, 3);
        assertCounts(render(Projections.computed("x", current().<MqlInteger>getArray("a").sum(v -> v.add(of(1))))), 3, 3);
    }

    @Test
    public void m40MaxOfAnArrayCountsOnce() {
        // C, getArray and max: 3 calls. The generated size, eq, cond and maxN add 0. Total 3, 3.
        assertCounts(render(Projections.computed("x", current().<MqlInteger>getArray("a").max(of(1)))), 3, 3);
    }

    @Test
    public void m41SwitchOnCountsItsReceiverAndNotItsBranchCalls() {
        // C, G(a) and switchIntegerOn: 3 calls. The add in the branch runs at render, so it is not counted. Total 3, 3.
        assertCounts(render(Projections.computed("x", current().getInteger("a").switchIntegerOn(on -> on
                .isNumber(v -> v.add(of(1)))
                .defaults(v -> of(0))))), 3, 3);
    }

    @Test
    public void m42PassToCountsTheCallsOfItsLambdaAndNotItsOwnCall() {
        // C and G(a): 2 calls. passIntegerTo returns the node of its lambda, so it adds no count. The lambda runs at construction.
        // Its add counts 1 + 2 (the receiver is this, so it carries the 2 calls). Total 3, 3.
        assertCounts(render(Projections.computed("x", current().getInteger("a").passIntegerTo(i -> i.add(of(1))))), 3, 3);
    }

    @Test
    public void m44ReusedVariableCountsPerPlaceOfUse() {
        // x = C and G(a): 2 calls. x.add(x) counts the add (1) and x in each place (2 + 2). Total 5, 5.
        MqlInteger x = current().getInteger("a");
        assertCounts(render(Projections.computed("x", x.add(x))), 5, 5);
    }

    @Test
    public void m45PassLambdaThatUsesTheSubjectTwiceCountsEachUse() {
        // C and G(a): 2 calls. The lambda uses i twice, and each use carries the 2 calls. The add adds 1. Total 5, 5.
        assertCounts(render(Projections.computed("x", current().getInteger("a").passIntegerTo(i -> i.add(i)))), 5, 5);
    }

    @Test
    public void m46CallsInsideSwitchOnBranchesAreNotCounted() {
        // C and G(a): 2 calls. switchIntegerOn: 1 call. The add and the add in the default branch run at render. Total 3, 3.
        assertCounts(render(Projections.computed("x", current().getInteger("a").switchIntegerOn(on -> on
                .isNumber(v -> v.add(v))
                .defaults(v -> v.add(of(1)))))), 3, 3);
    }

    @Test
    public void m47AsMapAndAsDocumentAddNoCount() {
        // current() is 1 call. asDocument and asMap return this, as upstream, so each total is 1. Total 1, 1 each.
        assertCounts(render(Projections.computed("x", current().asMap().asDocument())), 1, 1);
        assertCounts(render(Projections.computed("x", current().asMap())), 1, 1);
    }

    @Test
    public void m43TwoClientsCountTheirOwnRenders() {
        TelemetryStore storeA = TelemetryStore.create();
        TelemetryStore storeB = TelemetryStore.create();
        CodecRegistry clientA = TelemetryCodecRegistry.forClient(MongoClientSettings.getDefaultCodecRegistry(),
                UuidRepresentation.JAVA_LEGACY, storeA);
        CodecRegistry clientB = TelemetryCodecRegistry.forClient(clientA, UuidRepresentation.JAVA_LEGACY, storeB);
        // A renders E3 (4 calls, plus the Filters node). B wraps the registry of A and renders E2 (3 calls, plus the Filters node).
        // The outer client B owns the count of its render.
        Filters.expr(e3()).toBsonDocument(Document.class, clientA);
        Filters.expr(e2()).toBsonDocument(Document.class, clientB);
        assertCounts(storeA.drain(), 5, 4);
        assertCounts(storeB.drain(), 4, 3);
    }

    private static MqlBoolean e2() {
        return current().getInteger("a").gte(of(5));
    }

    private static MqlBoolean e3() {
        return current().getInteger("a").add(of(1)).gte(of(5));
    }

    private Map<String, Long> render(final Bson value) {
        value.toBsonDocument(Document.class, registry);
        return store.drain();
    }

    private Map<String, Long> renderRawDocument(final Document document) {
        // The raw root renders lazily. The size call unwraps it, so the nested expressions render.
        document.toBsonDocument(Document.class, registry).size();
        return store.drain();
    }

    private static void assertCounts(final Map<String, Long> deltas, final long queryBuilders, final long mqlBuilders) {
        assertEquals(queryBuilders, deltas.getOrDefault("queryBuilders", 0L));
        assertEquals(mqlBuilders, deltas.getOrDefault("mqlBuilders", 0L));
    }
}
