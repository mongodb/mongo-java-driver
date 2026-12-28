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

import com.mongodb.assertions.Assertions;
import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.bson.BsonValue;
import org.bson.codecs.configuration.CodecRegistry;

import java.util.Collections;
import java.util.function.BinaryOperator;
import java.util.function.Function;

import static com.mongodb.assertions.Assertions.fail;
import static com.mongodb.client.model.mql.MqlValues.of;
import static com.mongodb.client.model.mql.MqlValues.ofNull;
import static com.mongodb.client.model.mql.MqlValues.ofStringArray;

final class MqlExpression<T extends MqlValue>
        implements MqlValue, MqlBoolean, MqlInteger, MqlNumber,
        MqlString, MqlDate, MqlDocument, MqlArray<T>, MqlMap<T>, MqlEntry<T> {

    private final Function<CodecRegistry, AstPlaceholder> fn;
    private final int written;

    MqlExpression(final Function<CodecRegistry, AstPlaceholder> fn) {
        this(fn, 0);
    }

    /**
     * @param fn the render function of the node
     * @param written the number of user-invoked MQL methods in the expression, counted per place of use. A literal has 0.
     */
    MqlExpression(final Function<CodecRegistry, AstPlaceholder> fn, final int written) {
        this.fn = fn;
        this.written = written;
    }

    /**
     * Gets the number of user-invoked MQL methods in this expression.
     *
     * @return the count, which the codec adds to the counters once per rendered root expression
     */
    int written() {
        return written;
    }

    /**
     * Counts one user call on this expression. The call counts 1, and the receiver adds its own count.
     *
     * @return the count of the new node
     */
    private int calls() {
        return 1 + written;
    }

    /**
     * Counts one user call on this expression with one operand. The call counts 1, and the receiver and the operand add their own counts.
     *
     * @param a the operand of the call
     * @return the count of the new node
     */
    private int calls(final MqlValue a) {
        return 1 + written + written(a);
    }

    /**
     * Counts one user call on this expression with two operands. The call counts 1, and the receiver and the operands add their own counts.
     *
     * @param a the first operand of the call
     * @param b the second operand of the call
     * @return the count of the new node
     */
    private int calls(final MqlValue a, final MqlValue b) {
        return 1 + written + written(a) + written(b);
    }

    private static int written(final MqlValue value) {
        return ((MqlExpression<?>) value).written;
    }

    /**
     * Exposes the evaluated BsonValue so that this mql expression may be used
     * in aggregations. Non-public, as it is intended to be used only by the
     * {@link MqlExpressionCodec}.
     */
    BsonValue toBsonValue(final CodecRegistry codecRegistry) {
        return fn.apply(codecRegistry).bsonValue;
    }

    private AstPlaceholder astDoc(final String name, final BsonDocument value) {
        return new AstPlaceholder(new BsonDocument(name, value));
    }

    @Override
    public MqlString getKey() {
        return new MqlExpression<>(getFieldInternal("k"), calls());
    }

    @Override
    public T getValue() {
        return newMqlExpression(getFieldInternal("v"), calls());
    }

    @Override
    public MqlEntry<T> setValue(final T value) {
        Assertions.notNull("value", value);
        return setFieldInternal("v", value, calls(value));
    }

    @Override
    public MqlEntry<T> setKey(final MqlString key) {
        Assertions.notNull("key", key);
        return setFieldInternal("k", key, calls(key));
    }

    static final class AstPlaceholder {
        private final BsonValue bsonValue;

        AstPlaceholder(final BsonValue bsonValue) {
            this.bsonValue = bsonValue;
        }
    }

    private Function<CodecRegistry, AstPlaceholder> ast(final String name) {
        return (cr) -> new AstPlaceholder(new BsonDocument(name, this.toBsonValue(cr)));
    }

    // in cases where we must wrap the first argument in an array
    private Function<CodecRegistry, AstPlaceholder> astWrapped(final String name) {
        return (cr) -> new AstPlaceholder(new BsonDocument(name,
                new BsonArray(Collections.singletonList(this.toBsonValue(cr)))));
    }

    private Function<CodecRegistry, AstPlaceholder> ast(final String name, final MqlValue param1) {
        return (cr) -> {
            BsonArray value = new BsonArray();
            value.add(this.toBsonValue(cr));
            value.add(toBsonValue(cr, param1));
            return new AstPlaceholder(new BsonDocument(name, value));
        };
    }

    private Function<CodecRegistry, AstPlaceholder> ast(final String name, final MqlValue param1, final MqlValue param2) {
        return (cr) -> {
            BsonArray value = new BsonArray();
            value.add(this.toBsonValue(cr));
            value.add(toBsonValue(cr, param1));
            value.add(toBsonValue(cr, param2));
            return new AstPlaceholder(new BsonDocument(name, value));
        };
    }

    /**
     * Takes an expression and converts it to a BsonValue. MqlExpression will be
     * the only implementation of Expression and all subclasses, so this will
     * not mis-cast an expression as anything else.
     */
    static BsonValue toBsonValue(final CodecRegistry cr, final MqlValue mqlValue) {
        return ((MqlExpression<?>) mqlValue).toBsonValue(cr);
    }

    /**
     * Converts an MqlExpression to any subtype of Expression. Users must not
     * extend Expression or its subtypes, so MqlExpression will implement any R.
     */
    @SuppressWarnings("unchecked")
    <R extends MqlValue> R assertImplementsAllExpressions() {
        return (R) this;
    }

    private static <R extends MqlValue> R newMqlExpression(final Function<CodecRegistry, AstPlaceholder> ast) {
        return new MqlExpression<>(ast).assertImplementsAllExpressions();
    }

    private static <R extends MqlValue> R newMqlExpression(final Function<CodecRegistry, AstPlaceholder> ast, final int written) {
        return new MqlExpression<>(ast, written).assertImplementsAllExpressions();
    }

    private <R extends MqlValue> R variable(final String variable) {
        return newMqlExpression((cr) -> new AstPlaceholder(new BsonString(variable)));
    }

    /** @see MqlBoolean */

    @Override
    public MqlBoolean not() {
        return new MqlExpression<>(ast("$not"), calls());
    }

    @Override
    public MqlBoolean or(final MqlBoolean other) {
        Assertions.notNull("other", other);
        return new MqlExpression<>(ast("$or", other), calls(other));
    }

    @Override
    public MqlBoolean and(final MqlBoolean other) {
        Assertions.notNull("other", other);
        return new MqlExpression<>(ast("$and", other), calls(other));
    }

    @Override
    public <R extends MqlValue> R cond(final R ifTrue, final R ifFalse) {
        Assertions.notNull("ifTrue", ifTrue);
        Assertions.notNull("ifFalse", ifFalse);
        return condInternal(ifTrue, ifFalse, calls(ifTrue, ifFalse));
    }

    <R extends MqlValue> R condInternal(final R ifTrue, final R ifFalse, final int written) {
        return newMqlExpression(ast("$cond", ifTrue, ifFalse), written);
    }

    /** @see MqlDocument */

    private Function<CodecRegistry, AstPlaceholder> getFieldInternal(final String fieldName) {
        return (cr) -> {
            BsonValue value = fieldName.startsWith("$")
                    ? new BsonDocument("$literal", new BsonString(fieldName))
                    : new BsonString(fieldName);
            return astDoc("$getField", new BsonDocument()
                    .append("input", this.fn.apply(cr).bsonValue)
                    .append("field", value));
        };
    }

    @Override
    public MqlValue getField(final String fieldName) {
        Assertions.notNull("fieldName", fieldName);
        return new MqlExpression<>(getFieldInternal(fieldName), calls());
    }

    @Override
    public MqlBoolean getBoolean(final String fieldName) {
        Assertions.notNull("fieldName", fieldName);
        return new MqlExpression<>(getFieldInternal(fieldName), calls());
    }

    @Override
    public MqlBoolean getBoolean(final String fieldName, final MqlBoolean other) {
        Assertions.notNull("fieldName", fieldName);
        Assertions.notNull("other", other);
        return getBooleanInternal(fieldName, other, calls(other));
    }

    private MqlBoolean getBooleanInternal(final String fieldName, final MqlBoolean other, final int written) {
        return new MqlExpression<>(getFieldInternal(fieldName), 0).isBooleanOrInternal(other, written);
    }

    @Override
    public MqlNumber getNumber(final String fieldName) {
        Assertions.notNull("fieldName", fieldName);
        return new MqlExpression<>(getFieldInternal(fieldName), calls());
    }

    @Override
    public MqlNumber getNumber(final String fieldName, final MqlNumber other) {
        Assertions.notNull("fieldName", fieldName);
        Assertions.notNull("other", other);
        return getNumberInternal(fieldName, other, calls(other));
    }

    private MqlNumber getNumberInternal(final String fieldName, final MqlNumber other, final int written) {
        return new MqlExpression<>(getFieldInternal(fieldName), 0).isNumberOrInternal(other, written);
    }

    @Override
    public MqlInteger getInteger(final String fieldName) {
        Assertions.notNull("fieldName", fieldName);
        return new MqlExpression<>(getFieldInternal(fieldName), calls());
    }

    @Override
    public MqlInteger getInteger(final String fieldName, final MqlInteger other) {
        Assertions.notNull("fieldName", fieldName);
        Assertions.notNull("other", other);
        return getIntegerInternal(fieldName, other, calls(other));
    }

    private MqlInteger getIntegerInternal(final String fieldName, final MqlInteger other, final int written) {
        return new MqlExpression<>(getFieldInternal(fieldName), 0).isIntegerOrInternal(other, written);
    }

    @Override
    public MqlString getString(final String fieldName) {
        Assertions.notNull("fieldName", fieldName);
        return new MqlExpression<>(getFieldInternal(fieldName), calls());
    }

    @Override
    public MqlString getString(final String fieldName, final MqlString other) {
        Assertions.notNull("fieldName", fieldName);
        Assertions.notNull("other", other);
        return getStringInternal(fieldName, other, calls(other));
    }

    private MqlString getStringInternal(final String fieldName, final MqlString other, final int written) {
        return new MqlExpression<>(getFieldInternal(fieldName), 0).isStringOrInternal(other, written);
    }

    @Override
    public MqlDate getDate(final String fieldName) {
        Assertions.notNull("fieldName", fieldName);
        return new MqlExpression<>(getFieldInternal(fieldName), calls());
    }

    @Override
    public MqlDate getDate(final String fieldName, final MqlDate other) {
        Assertions.notNull("fieldName", fieldName);
        Assertions.notNull("other", other);
        return getDateInternal(fieldName, other, calls(other));
    }

    private MqlDate getDateInternal(final String fieldName, final MqlDate other, final int written) {
        return new MqlExpression<>(getFieldInternal(fieldName), 0).isDateOrInternal(other, written);
    }

    @Override
    public MqlDocument getDocument(final String fieldName) {
        Assertions.notNull("fieldName", fieldName);
        return new MqlExpression<>(getFieldInternal(fieldName), calls());
    }

    @Override
    public <R extends MqlValue> MqlMap<R> getMap(final String fieldName) {
        Assertions.notNull("fieldName", fieldName);
        return new MqlExpression<>(getFieldInternal(fieldName), calls());
    }

    @Override
    public <R extends MqlValue> MqlMap<R> getMap(final String fieldName, final MqlMap<? extends R> other) {
        Assertions.notNull("fieldName", fieldName);
        Assertions.notNull("other", other);
        return getMapInternal(fieldName, other, calls(other));
    }

    private <R extends MqlValue> MqlMap<R> getMapInternal(final String fieldName, final MqlMap<? extends R> other, final int written) {
        return new MqlExpression<>(getFieldInternal(fieldName), 0).isMapOrInternal(other, written);
    }

    @Override
    public MqlDocument getDocument(final String fieldName, final MqlDocument other) {
        Assertions.notNull("fieldName", fieldName);
        Assertions.notNull("other", other);
        return getDocumentInternal(fieldName, other, calls(other));
    }

    private MqlDocument getDocumentInternal(final String fieldName, final MqlDocument other, final int written) {
        return new MqlExpression<>(getFieldInternal(fieldName), 0).isDocumentOrInternal(other, written);
    }

    @Override
    public <R extends MqlValue> MqlArray<R> getArray(final String fieldName) {
        Assertions.notNull("fieldName", fieldName);
        return new MqlExpression<>(getFieldInternal(fieldName), calls());
    }

    @Override
    public <R extends MqlValue> MqlArray<R> getArray(final String fieldName, final MqlArray<? extends R> other) {
        Assertions.notNull("fieldName", fieldName);
        Assertions.notNull("other", other);
        return getArrayInternal(fieldName, other, calls(other));
    }

    private <R extends MqlValue> MqlArray<R> getArrayInternal(final String fieldName, final MqlArray<? extends R> other, final int written) {
        return new MqlExpression<>(getFieldInternal(fieldName), 0).isArrayOrInternal(other, written);
    }

    @Override
    public MqlDocument merge(final MqlDocument other) {
        Assertions.notNull("other", other);
        return new MqlExpression<>(ast("$mergeObjects", other), calls(other));
    }

    @Override
    public MqlDocument setField(final String fieldName, final MqlValue value) {
        Assertions.notNull("fieldName", fieldName);
        Assertions.notNull("value", value);
        return setFieldInternal(fieldName, value, calls(value));
    }

    MqlExpression<T> setFieldInternal(final String fieldName, final MqlValue value, final int written) {
        Assertions.notNull("fieldName", fieldName);
        return new MqlExpression<>((cr) -> astDoc("$setField", new BsonDocument()
                .append("field", new BsonString(fieldName))
                .append("input", this.toBsonValue(cr))
                .append("value", toBsonValue(cr, value))), written);
    }

    @Override
    public MqlDocument unsetField(final String fieldName) {
        Assertions.notNull("fieldName", fieldName);
        return newMqlExpression((cr) -> astDoc("$unsetField", new BsonDocument()
                .append("field", new BsonString(fieldName))
                .append("input", this.toBsonValue(cr))), calls());
    }

    /** @see MqlValue */

    @Override
    public <R extends MqlValue> R passTo(final Function<? super MqlValue, ? extends R> f) {
        Assertions.notNull("f", f);
        return f.apply(this.assertImplementsAllExpressions());
    }

    @Override
    public <R extends MqlValue> R switchOn(final Function<Branches<MqlValue>, ? extends BranchesTerminal<MqlValue, ? extends R>> mapping) {
        Assertions.notNull("mapping", mapping);
        return switchMapInternal(this.assertImplementsAllExpressions(), mapping.apply(new Branches<>()), calls());
    }

    @Override
    public <R extends MqlValue> R passBooleanTo(final Function<? super MqlBoolean, ? extends R> f) {
        Assertions.notNull("f", f);
        return f.apply(this.assertImplementsAllExpressions());
    }

    @Override
    public <R extends MqlValue> R switchBooleanOn(final Function<Branches<MqlBoolean>, ? extends BranchesTerminal<MqlBoolean, ? extends R>> mapping) {
        Assertions.notNull("mapping", mapping);
        return switchMapInternal(this.assertImplementsAllExpressions(), mapping.apply(new Branches<>()), calls());
    }

    @Override
    public <R extends MqlValue> R passIntegerTo(final Function<? super MqlInteger, ? extends R> f) {
        Assertions.notNull("f", f);
        return f.apply(this.assertImplementsAllExpressions());
    }

    @Override
    public <R extends MqlValue> R switchIntegerOn(final Function<Branches<MqlInteger>, ? extends BranchesTerminal<MqlInteger, ? extends R>> mapping) {
        Assertions.notNull("mapping", mapping);
        return switchMapInternal(this.assertImplementsAllExpressions(), mapping.apply(new Branches<>()), calls());
    }

    @Override
    public <R extends MqlValue> R passNumberTo(final Function<? super MqlNumber, ? extends R> f) {
        Assertions.notNull("f", f);
        return f.apply(this.assertImplementsAllExpressions());
    }

    @Override
    public <R extends MqlValue> R switchNumberOn(final Function<Branches<MqlNumber>, ? extends BranchesTerminal<MqlNumber, ? extends R>> mapping) {
        Assertions.notNull("mapping", mapping);
        return switchMapInternal(this.assertImplementsAllExpressions(), mapping.apply(new Branches<>()), calls());
    }

    @Override
    public <R extends MqlValue> R passStringTo(final Function<? super MqlString, ? extends R> f) {
        Assertions.notNull("f", f);
        return f.apply(this.assertImplementsAllExpressions());
    }

    @Override
    public <R extends MqlValue> R switchStringOn(final Function<Branches<MqlString>, ? extends BranchesTerminal<MqlString, ? extends R>> mapping) {
        Assertions.notNull("mapping", mapping);
        return switchMapInternal(this.assertImplementsAllExpressions(), mapping.apply(new Branches<>()), calls());
    }

    @Override
    public <R extends MqlValue> R passDateTo(final Function<? super MqlDate, ? extends R> f) {
        Assertions.notNull("f", f);
        return f.apply(this.assertImplementsAllExpressions());
    }

    @Override
    public <R extends MqlValue> R switchDateOn(final Function<Branches<MqlDate>, ? extends BranchesTerminal<MqlDate, ? extends R>> mapping) {
        Assertions.notNull("mapping", mapping);
        return switchMapInternal(this.assertImplementsAllExpressions(), mapping.apply(new Branches<>()), calls());
    }

    @Override
    public <R extends MqlValue> R passArrayTo(final Function<? super MqlArray<T>, ? extends R> f) {
        Assertions.notNull("f", f);
        return f.apply(this.assertImplementsAllExpressions());
    }

    @Override
    public <R extends MqlValue> R switchArrayOn(final Function<Branches<MqlArray<T>>, ? extends BranchesTerminal<MqlArray<T>, ? extends R>> mapping) {
        Assertions.notNull("mapping", mapping);
        return switchMapInternal(this.assertImplementsAllExpressions(), mapping.apply(new Branches<>()), calls());
    }

    @Override
    public <R extends MqlValue> R passMapTo(final Function<? super MqlMap<T>, ? extends R> f) {
        Assertions.notNull("f", f);
        return f.apply(this.assertImplementsAllExpressions());
    }

    @Override
    public <R extends MqlValue> R switchMapOn(final Function<Branches<MqlMap<T>>, ? extends BranchesTerminal<MqlMap<T>, ? extends R>> mapping) {
        Assertions.notNull("mapping", mapping);
        return switchMapInternal(this.assertImplementsAllExpressions(), mapping.apply(new Branches<>()), calls());
    }

    @Override
    public <R extends MqlValue> R passDocumentTo(final Function<? super MqlDocument, ? extends R> f) {
        Assertions.notNull("f", f);
        return f.apply(this.assertImplementsAllExpressions());
    }

    @Override
    public <R extends MqlValue> R switchDocumentOn(final Function<Branches<MqlDocument>, ? extends BranchesTerminal<MqlDocument, ? extends R>> mapping) {
        Assertions.notNull("mapping", mapping);
        return switchMapInternal(this.assertImplementsAllExpressions(), mapping.apply(new Branches<>()), calls());
    }

    /**
     * Builds a switch node. The branch lambdas run at render time only, as upstream. Calls that the user writes inside a branch
     * lambda are not counted, because the lambda does not run at construction. The switch counts the calls that the caller passes.
     *
     * @param value the subject of the switch
     * @param construct the branches, built by the caller
     * @param calls the count of the switch node
     */
    private <T0 extends MqlValue, R0 extends MqlValue> R0 switchMapInternal(
            final T0 value, final BranchesTerminal<T0, R0> construct, final int calls) {
        return newMqlExpression((cr) -> {
            BsonArray branches = new BsonArray();
            for (Function<T0, SwitchCase<R0>> fn : construct.getBranches()) {
                SwitchCase<R0> result = fn.apply(value);
                branches.add(new BsonDocument()
                        .append("case", toBsonValue(cr, result.getCaseValue()))
                        .append("then", toBsonValue(cr, result.getThenValue())));
            }
            BsonDocument switchBson = new BsonDocument().append("branches", branches);
            if (construct.getDefaults() != null) {
                switchBson = switchBson.append("default", toBsonValue(cr, construct.getDefaults().apply(value)));
            }
            return astDoc("$switch", switchBson);
        }, calls);
    }

    @Override
    public MqlBoolean eq(final MqlValue other) {
        Assertions.notNull("other", other);
        return eqInternal(other, calls(other));
    }

    MqlExpression<MqlValue> eqInternal(final MqlValue other, final int written) {
        return new MqlExpression<>(ast("$eq", other), written);
    }

    @Override
    public MqlBoolean ne(final MqlValue other) {
        Assertions.notNull("other", other);
        return neInternal(other, calls(other));
    }

    MqlExpression<MqlValue> neInternal(final MqlValue other, final int written) {
        return new MqlExpression<>(ast("$ne", other), written);
    }

    @Override
    public MqlBoolean gt(final MqlValue other) {
        Assertions.notNull("other", other);
        return new MqlExpression<>(ast("$gt", other), calls(other));
    }

    @Override
    public MqlBoolean gte(final MqlValue other) {
        Assertions.notNull("other", other);
        return new MqlExpression<>(ast("$gte", other), calls(other));
    }

    @Override
    public MqlBoolean lt(final MqlValue other) {
        Assertions.notNull("other", other);
        return new MqlExpression<>(ast("$lt", other), calls(other));
    }

    @Override
    public MqlBoolean lte(final MqlValue other) {
        Assertions.notNull("other", other);
        return new MqlExpression<>(ast("$lte", other), calls(other));
    }

    /**
     * The internal type checks below build their nodes with count 0. They are the cases of the switches, and the helpers that use
     * them count once, in the helper.
     */
    private MqlExpression<MqlValue> typeIs(final String type) {
        return new MqlExpression<>(astWrapped("$type")).eqInternal(of(type), 0);
    }

    MqlExpression<MqlValue> isBoolean() {
        return typeIs("bool");
    }

    @Override
    public MqlBoolean isBooleanOr(final MqlBoolean other) {
        Assertions.notNull("other", other);
        return isBooleanOrInternal(other, calls(other));
    }

    MqlBoolean isBooleanOrInternal(final MqlBoolean other, final int written) {
        return isBoolean().condInternal(this, other, written);
    }

    MqlExpression<MqlValue> isNumber() {
        return new MqlExpression<>(astWrapped("$isNumber"));
    }

    @Override
    public MqlNumber isNumberOr(final MqlNumber other) {
        Assertions.notNull("other", other);
        return isNumberOrInternal(other, calls(other));
    }

    MqlNumber isNumberOrInternal(final MqlNumber other, final int written) {
        return isNumber().condInternal(this, other, written);
    }

    MqlBoolean isInteger() {
        return switchMapInternal(this, new Branches<MqlValue>()
                .isNumber(v -> v.round().eq(v))
                .defaults(v -> of(false)), 0);
    }

    @Override
    public MqlInteger isIntegerOr(final MqlInteger other) {
        Assertions.notNull("other", other);
        /*
        The server does not evaluate both branches of and/or/cond unless needed.
        However, the server has a pipeline optimization stage prior to
        evaluation that does attempt to optimize both branches, and fails with
        "Failed to optimize pipeline" when there is a problem arising from the
        use of literals and typed expressions. Using "switch" avoids this,
        otherwise we could just use:
        this.isNumber().and(this.eq(this.round()))
        */
        return isIntegerOrInternal(other, calls(other));
    }

    MqlInteger isIntegerOrInternal(final MqlInteger other, final int written) {
        return switchMapInternal(this, new Branches<MqlValue>()
                .isNumber(v -> (MqlInteger) v.round().eq(v).cond(v, other))
                .defaults(v -> other), written);
    }

    MqlExpression<MqlValue> isString() {
        return typeIs("string");
    }

    @Override
    public MqlString isStringOr(final MqlString other) {
        Assertions.notNull("other", other);
        return isStringOrInternal(other, calls(other));
    }

    MqlString isStringOrInternal(final MqlString other, final int written) {
        return isString().condInternal(this, other, written);
    }

    MqlExpression<MqlValue> isDate() {
        return ((MqlExpression<?>) ofStringArray("date")).containsInternal(new MqlExpression<>(astWrapped("$type")), 0);
    }

    @Override
    public MqlDate isDateOr(final MqlDate other) {
        Assertions.notNull("other", other);
        return isDateOrInternal(other, calls(other));
    }

    MqlDate isDateOrInternal(final MqlDate other, final int written) {
        return isDate().condInternal(this, other, written);
    }

    MqlExpression<MqlValue> isArray() {
        return new MqlExpression<>(astWrapped("$isArray"));
    }

    /**
     * checks if array (but cannot check type)
     * user asserts array is of type R
     *
     * @param other
     * @return
     * @param <R>
     */
    @SuppressWarnings("unchecked")
    @Override
    public <R extends MqlValue> MqlArray<R> isArrayOr(final MqlArray<? extends R> other) {
        Assertions.notNull("other", other);
        return isArrayOrInternal(other, calls(other));
    }

    @SuppressWarnings("unchecked")
    <R extends MqlValue> MqlArray<R> isArrayOrInternal(final MqlArray<? extends R> other, final int written) {
        return (MqlArray<R>) isArray().condInternal(this.assertImplementsAllExpressions(), other, written);
    }

    MqlExpression<MqlValue> isDocumentOrMap() {
        return typeIs("object");
    }

    @Override
    public <R extends MqlDocument> R isDocumentOr(final R other) {
        Assertions.notNull("other", other);
        return isDocumentOrInternal(other, calls(other));
    }

    <R extends MqlDocument> R isDocumentOrInternal(final R other, final int written) {
        return isDocumentOrMap().condInternal(this.assertImplementsAllExpressions(), other, written);
    }

    @Override
    public <R extends MqlValue> MqlMap<R> isMapOr(final MqlMap<? extends R> other) {
        Assertions.notNull("other", other);
        return isMapOrInternal(other, calls(other));
    }

    <R extends MqlValue> MqlMap<R> isMapOrInternal(final MqlMap<? extends R> other, final int written) {
        return newMqlExpression(isDocumentOrMap().ast("$cond", this.assertImplementsAllExpressions(), other), written);
    }

    MqlBoolean isNull() {
        return eqInternal(ofNull(), 0);
    }

    @Override
    public MqlString asString() {
        return new MqlExpression<>(astWrapped("$toString"), calls());
    }

    private Function<CodecRegistry, AstPlaceholder> convertInternal(final String to, final MqlValue other) {
        return (cr) -> astDoc("$convert", new BsonDocument()
                .append("input", this.fn.apply(cr).bsonValue)
                .append("onError", toBsonValue(cr, other))
                .append("to", new BsonString(to)));
    }

    @Override
    public MqlInteger parseInteger() {
        MqlValue asLong = new MqlExpression<>(ast("$toLong"));
        return new MqlExpression<>(convertInternal("int", asLong), calls());
    }

    /** @see MqlArray */

    @Override
    public <R extends MqlValue> MqlArray<R> map(final Function<? super T, ? extends R> in) {
        Assertions.notNull("in", in);
        return mapInternal(in, calls());
    }

    // The lambda runs at render time, as upstream. The calls that the user writes inside the lambda are not counted.
    <X extends MqlValue> MqlExpression<X> mapInternal(final Function<? super T, ?> in, final int written) {
        T varThis = variable("$$this");
        return new MqlExpression<>((cr) -> astDoc("$map", new BsonDocument()
                .append("input", this.toBsonValue(cr))
                .append("in", toBsonValue(cr, (MqlValue) in.apply(varThis)))), written);
    }

    @Override
    public MqlArray<T> filter(final Function<? super T, ? extends MqlBoolean> predicate) {
        Assertions.notNull("predicate", predicate);
        T varThis = variable("$$this");
        return new MqlExpression<>((cr) -> astDoc("$filter", new BsonDocument()
                .append("input", this.toBsonValue(cr))
                .append("cond", toBsonValue(cr, predicate.apply(varThis)))), calls());
    }

    MqlArray<T> sort() {
        return new MqlExpression<>((cr) -> astDoc("$sortArray", new BsonDocument()
                .append("input", this.toBsonValue(cr))
                .append("sortBy", new BsonInt32(1))));
    }

    // The lambda runs at render time, as upstream. The calls that the user writes inside the lambda are not counted.
    T reduceInternal(final T initialValue, final BinaryOperator<T> in, final int written) {
        T varThis = variable("$$this");
        T varValue = variable("$$value");
        return newMqlExpression((cr) -> astDoc("$reduce", new BsonDocument()
                .append("input", this.toBsonValue(cr))
                .append("initialValue", toBsonValue(cr, initialValue))
                .append("in", toBsonValue(cr, in.apply(varValue, varThis)))), written);
    }

    @Override
    public MqlBoolean any(final Function<? super T, MqlBoolean> predicate) {
        Assertions.notNull("predicate", predicate);
        return anyInternal(predicate, calls());
    }

    MqlBoolean anyInternal(final Function<? super T, MqlBoolean> predicate, final int written) {
        MqlExpression<MqlBoolean> array = mapInternal(predicate, 0);
        return array.reduceInternal(of(false), (a, b) -> a.or(b), written);
    }

    @Override
    public MqlBoolean all(final Function<? super T, MqlBoolean> predicate) {
        Assertions.notNull("predicate", predicate);
        return allInternal(predicate, calls());
    }

    MqlBoolean allInternal(final Function<? super T, MqlBoolean> predicate, final int written) {
        MqlExpression<MqlBoolean> array = mapInternal(predicate, 0);
        return array.reduceInternal(of(true), (a, b) -> a.and(b), written);
    }

    @SuppressWarnings("unchecked")
    @Override
    public MqlNumber sum(final Function<? super T, ? extends MqlNumber> mapper) {
        Assertions.notNull("mapper", mapper);
        return sumInternal(mapper, calls());
    }

    // no sum that returns IntegerExpression, both have same erasure
    MqlNumber sumInternal(final Function<? super T, ? extends MqlNumber> mapper, final int written) {
        MqlExpression<MqlNumber> array = mapInternal(mapper, 0);
        return array.reduceInternal(of(0), (a, b) -> a.add(b), written);
    }

    @SuppressWarnings("unchecked")
    @Override
    public MqlNumber multiply(final Function<? super T, ? extends MqlNumber> mapper) {
        Assertions.notNull("mapper", mapper);
        return multiplyInternal(mapper, calls());
    }

    MqlNumber multiplyInternal(final Function<? super T, ? extends MqlNumber> mapper, final int written) {
        MqlExpression<MqlNumber> array = mapInternal(mapper, 0);
        return array.reduceInternal(of(1), (MqlNumber a, MqlNumber b) -> a.multiply(b), written);
    }

    @Override
    public T max(final T other) {
        Assertions.notNull("other", other);
        return maxInternal(other, calls(other));
    }

    T maxInternal(final T other, final int written) {
        return sizeInternal(0).eqInternal(of(0), 0)
                .condInternal(other, maxNInternal(of(1), 0).firstInternal(0), written);
    }

    @Override
    public T min(final T other) {
        Assertions.notNull("other", other);
        return minInternal(other, calls(other));
    }

    T minInternal(final T other, final int written) {
        return sizeInternal(0).eqInternal(of(0), 0)
                .condInternal(other, minNInternal(of(1), 0).firstInternal(0), written);
    }

    @Override
    public MqlArray<T> maxN(final MqlInteger n) {
        Assertions.notNull("n", n);
        return maxNInternal(n, calls(n));
    }

    MqlExpression<T> maxNInternal(final MqlInteger n, final int written) {
        return new MqlExpression<>((CodecRegistry cr) -> astDoc("$maxN", new BsonDocument()
                .append("input", toBsonValue(cr, this))
                .append("n", toBsonValue(cr, n))), written);
    }

    @Override
    public MqlArray<T> minN(final MqlInteger n) {
        Assertions.notNull("n", n);
        return minNInternal(n, calls(n));
    }

    MqlExpression<T> minNInternal(final MqlInteger n, final int written) {
        return new MqlExpression<>((CodecRegistry cr) -> astDoc("$minN", new BsonDocument()
                .append("input", toBsonValue(cr, this))
                .append("n", toBsonValue(cr, n))), written);
    }

    @Override
    public MqlString joinStrings(final Function<? super T, MqlString> mapper) {
        Assertions.notNull("mapper", mapper);
        return joinStringsInternal(mapper, calls());
    }

    MqlString joinStringsInternal(final Function<? super T, MqlString> mapper, final int written) {
        MqlExpression<MqlString> array = mapInternal(mapper, 0);
        return array.reduceInternal(of(""), (a, b) -> a.append(b), written);
    }

    @Override
    public <R extends MqlValue> MqlArray<R> concatArrays(final Function<? super T, ? extends MqlArray<? extends R>> mapper) {
        Assertions.notNull("mapper", mapper);
        return concatArraysInternal(mapper, calls());
    }

    @SuppressWarnings("unchecked")
    <R extends MqlValue> MqlArray<R> concatArraysInternal(final Function<? super T, ? extends MqlArray<? extends R>> mapper, final int written) {
        MqlExpression<MqlArray<R>> array = mapInternal(mapper, 0);
        return array.reduceInternal(MqlValues.ofArray(), (a, b) -> a.concat(b), written);
    }

    @Override
    public <R extends MqlValue> MqlArray<R> unionArrays(final Function<? super T, ? extends MqlArray<? extends R>> mapper) {
        Assertions.notNull("mapper", mapper);
        Assertions.notNull("mapper", mapper);
        return unionArraysInternal(mapper, calls());
    }

    @SuppressWarnings("unchecked")
    <R extends MqlValue> MqlArray<R> unionArraysInternal(final Function<? super T, ? extends MqlArray<? extends R>> mapper, final int written) {
        MqlExpression<MqlArray<R>> array = mapInternal(mapper, 0);
        return array.reduceInternal(MqlValues.ofArray(), (a, b) -> a.union(b), written);
    }

    @Override
    public MqlInteger size() {
        return sizeInternal(calls());
    }

    MqlExpression<MqlValue> sizeInternal(final int written) {
        return new MqlExpression<>(astWrapped("$size"), written);
    }

    @Override
    public T elementAt(final MqlInteger i) {
        Assertions.notNull("i", i);
        return new MqlExpression<>(ast("$arrayElemAt", i), calls(i))
                .assertImplementsAllExpressions();
    }

    @Override
    public T first() {
        return firstInternal(calls());
    }

    T firstInternal(final int written) {
        return new MqlExpression<>(astWrapped("$first"), written)
                .assertImplementsAllExpressions();
    }

    @Override
    public T last() {
        return new MqlExpression<>(astWrapped("$last"), calls())
                .assertImplementsAllExpressions();
    }

    @Override
    public MqlBoolean contains(final T value) {
        Assertions.notNull("value", value);
        return containsInternal(value, calls(value));
    }

    MqlExpression<MqlValue> containsInternal(final MqlValue value, final int written) {
        String name = "$in";
        return new MqlExpression<>((cr) -> {
            BsonArray array = new BsonArray();
            array.add(toBsonValue(cr, value));
            array.add(this.toBsonValue(cr));
            return new AstPlaceholder(new BsonDocument(name, array));
        }, written);
    }

    @Override
    public MqlArray<T> concat(final MqlArray<? extends T> other) {
        Assertions.notNull("other", other);
        return new MqlExpression<>(ast("$concatArrays", other), calls(other))
                .assertImplementsAllExpressions();
    }

    @Override
    public MqlArray<T> slice(final MqlInteger start, final MqlInteger length) {
        Assertions.notNull("start", start);
        Assertions.notNull("length", length);
        return new MqlExpression<>(ast("$slice", start, length), calls(start, length))
                .assertImplementsAllExpressions();
    }

    @Override
    public MqlArray<T> union(final MqlArray<? extends T> other) {
        Assertions.notNull("other", other);
        return new MqlExpression<>(ast("$setUnion", other), calls(other))
                .assertImplementsAllExpressions();
    }

    @Override
    public MqlArray<T> distinct() {
        return new MqlExpression<>(astWrapped("$setUnion"), calls());
    }


    /** @see MqlInteger
     *  @see MqlNumber */

    @Override
    public MqlInteger multiply(final MqlNumber other) {
        Assertions.notNull("other", other);
        return newMqlExpression(ast("$multiply", other), calls(other));
    }

    @Override
    public MqlNumber add(final MqlNumber other) {
        Assertions.notNull("other", other);
        return new MqlExpression<>(ast("$add", other), calls(other));
    }

    @Override
    public MqlNumber divide(final MqlNumber other) {
        Assertions.notNull("other", other);
        return new MqlExpression<>(ast("$divide", other), calls(other));
    }

    @Override
    public MqlNumber max(final MqlNumber other) {
        Assertions.notNull("other", other);
        return new MqlExpression<>(ast("$max", other), calls(other));
    }

    @Override
    public MqlNumber min(final MqlNumber other) {
        Assertions.notNull("other", other);
        return new MqlExpression<>(ast("$min", other), calls(other));
    }

    @Override
    public MqlInteger round() {
        return new MqlExpression<>(ast("$round"), calls());
    }

    @Override
    public MqlNumber round(final MqlInteger place) {
        Assertions.notNull("place", place);
        return new MqlExpression<>(ast("$round", place), calls(place));
    }

    @Override
    public MqlInteger multiply(final MqlInteger other) {
        Assertions.notNull("other", other);
        return new MqlExpression<>(ast("$multiply", other), calls(other));
    }

    @Override
    public MqlInteger abs() {
        return newMqlExpression(ast("$abs"), calls());
    }

    @Override
    public MqlDate millisecondsAsDate() {
        return newMqlExpression(ast("$toDate"), calls());
    }

    @Override
    public MqlNumber subtract(final MqlNumber other) {
        Assertions.notNull("other", other);
        return new MqlExpression<>(ast("$subtract", other), calls(other));
    }

    @Override
    public MqlInteger add(final MqlInteger other) {
        Assertions.notNull("other", other);
        return new MqlExpression<>(ast("$add", other), calls(other));
    }

    @Override
    public MqlInteger subtract(final MqlInteger other) {
        Assertions.notNull("other", other);
        return new MqlExpression<>(ast("$subtract", other), calls(other));
    }

    @Override
    public MqlInteger max(final MqlInteger other) {
        Assertions.notNull("other", other);
        return new MqlExpression<>(ast("$max", other), calls(other));
    }

    @Override
    public MqlInteger min(final MqlInteger other) {
        Assertions.notNull("other", other);
        return new MqlExpression<>(ast("$min", other), calls(other));
    }

    /** @see MqlDate */

    private MqlExpression<MqlValue> usingTimezone(final String name, final MqlString timezone) {
        return new MqlExpression<>((cr) -> astDoc(name, new BsonDocument()
                .append("date", this.toBsonValue(cr))
                .append("timezone", toBsonValue(cr, timezone))), calls(timezone));
    }

    @Override
    public MqlInteger year(final MqlString timezone) {
        Assertions.notNull("timezone", timezone);
        return usingTimezone("$year", timezone);
    }

    @Override
    public MqlInteger month(final MqlString timezone) {
        Assertions.notNull("timezone", timezone);
        return usingTimezone("$month", timezone);
    }

    @Override
    public MqlInteger dayOfMonth(final MqlString timezone) {
        Assertions.notNull("timezone", timezone);
        return usingTimezone("$dayOfMonth", timezone);
    }

    @Override
    public MqlInteger dayOfWeek(final MqlString timezone) {
        Assertions.notNull("timezone", timezone);
        return usingTimezone("$dayOfWeek", timezone);
    }

    @Override
    public MqlInteger dayOfYear(final MqlString timezone) {
        Assertions.notNull("timezone", timezone);
        return usingTimezone("$dayOfYear", timezone);
    }

    @Override
    public MqlInteger hour(final MqlString timezone) {
        Assertions.notNull("timezone", timezone);
        return usingTimezone("$hour", timezone);
    }

    @Override
    public MqlInteger minute(final MqlString timezone) {
        Assertions.notNull("timezone", timezone);
        return usingTimezone("$minute", timezone);
    }

    @Override
    public MqlInteger second(final MqlString timezone) {
        Assertions.notNull("timezone", timezone);
        return usingTimezone("$second", timezone);
    }

    @Override
    public MqlInteger week(final MqlString timezone) {
        Assertions.notNull("timezone", timezone);
        return usingTimezone("$week", timezone);
    }

    @Override
    public MqlInteger millisecond(final MqlString timezone) {
        Assertions.notNull("timezone", timezone);
        return usingTimezone("$millisecond", timezone);
    }

    @Override
    public MqlString asString(final MqlString timezone, final MqlString format) {
        Assertions.notNull("timezone", timezone);
        Assertions.notNull("format", format);
        return newMqlExpression((cr) -> astDoc("$dateToString", new BsonDocument()
                .append("date", this.toBsonValue(cr))
                .append("format", toBsonValue(cr, format))
                .append("timezone", toBsonValue(cr, timezone))), calls(timezone, format));
    }

    public MqlString asString(final MqlString timezone) {
        // Given that server versions < 7.1 return a wrong format, not implementing this method helps prevent users
        // from encountering the bug, described in DRIVERS-2620, by avoiding the method that requires a format as a parameter.
        throw fail();
    }

    @Override
    public MqlDate parseDate(final MqlString timezone, final MqlString format) {
        Assertions.notNull("timezone", timezone);
        Assertions.notNull("format", format);
        return newMqlExpression((cr) -> astDoc("$dateFromString", new BsonDocument()
                .append("dateString", this.toBsonValue(cr))
                .append("format", toBsonValue(cr, format))
                .append("timezone", toBsonValue(cr, timezone))), calls(timezone, format));
    }

    @Override
    public MqlDate parseDate(final MqlString format) {
        Assertions.notNull("format", format);
        return newMqlExpression((cr) -> astDoc("$dateFromString", new BsonDocument()
                .append("dateString", this.toBsonValue(cr))
                .append("format", toBsonValue(cr, format))), calls(format));
    }

    @Override
    public MqlDate parseDate() {
        return newMqlExpression((cr) -> astDoc("$dateFromString", new BsonDocument()
                .append("dateString", this.toBsonValue(cr))), calls());
    }

    /** @see MqlString */

    @Override
    public MqlString toLower() {
        return new MqlExpression<>(ast("$toLower"), calls());
    }

    @Override
    public MqlString toUpper() {
        return new MqlExpression<>(ast("$toUpper"), calls());
    }

    @Override
    public MqlString append(final MqlString other) {
        Assertions.notNull("other", other);
        return new MqlExpression<>(ast("$concat", other), calls(other));
    }

    @Override
    public MqlInteger length() {
        return new MqlExpression<>(ast("$strLenCP"), calls());
    }

    @Override
    public MqlInteger lengthBytes() {
        return new MqlExpression<>(ast("$strLenBytes"), calls());
    }

    @Override
    public MqlString substr(final MqlInteger start, final MqlInteger length) {
        Assertions.notNull("start", start);
        Assertions.notNull("length", length);
        return new MqlExpression<>(ast("$substrCP", start, length), calls(start, length));
    }

    @Override
    public MqlString substrBytes(final MqlInteger start, final MqlInteger length) {
        Assertions.notNull("start", start);
        Assertions.notNull("length", length);
        return new MqlExpression<>(ast("$substrBytes", start, length), calls(start, length));
    }

    @Override
    public MqlBoolean has(final MqlString key) {
        Assertions.notNull("key", key);
        return hasInternal(key, calls(key));
    }

    MqlBoolean hasInternal(final MqlString key, final int written) {
        return getInternal(key, 0).neInternal(ofRem(), written);
    }


    @Override
    public MqlBoolean hasField(final String fieldName) {
        Assertions.notNull("fieldName", fieldName);
        return hasInternal(of(fieldName), calls());
    }

    static <R extends MqlValue> R ofRem() {
        // $$REMOVE is intentionally not exposed to users
        return new MqlExpression<>((cr) -> new MqlExpression.AstPlaceholder(new BsonString("$$REMOVE")))
                .assertImplementsAllExpressions();
    }

    /** @see MqlMap
     * @see MqlEntry */

    @Override
    public T get(final MqlString key) {
        Assertions.notNull("key", key);
        return getInternal(key, calls(key)).assertImplementsAllExpressions();
    }

    MqlExpression<T> getInternal(final MqlString key, final int written) {
        return new MqlExpression<>((cr) -> astDoc("$getField", new BsonDocument()
                .append("input", this.toBsonValue(cr))
                .append("field", toBsonValue(cr, key))), written);
    }

    @Override
    public T get(final MqlString key, final T other) {
        Assertions.notNull("key", key);
        Assertions.notNull("other", other);
        return getOrInternal(key, other, calls(key, other));
    }

    T getOrInternal(final MqlString key, final T other, final int written) {
        MqlExpression<T> field = getInternal(key, 0);
        MqlExpression<MqlValue> missing = field.eqInternal(ofRem(), 0);
        return missing.condInternal(other, field.assertImplementsAllExpressions(), written);
    }

    @Override
    public MqlMap<T> set(final MqlString key, final T value) {
        Assertions.notNull("key", key);
        Assertions.notNull("value", value);
        return newMqlExpression((cr) -> astDoc("$setField", new BsonDocument()
                .append("field", toBsonValue(cr, key))
                .append("input", this.toBsonValue(cr))
                .append("value", toBsonValue(cr, value))), calls(key, value));
    }

    @Override
    public MqlMap<T> unset(final MqlString key) {
        Assertions.notNull("key", key);
        return newMqlExpression((cr) -> astDoc("$unsetField", new BsonDocument()
                .append("field", toBsonValue(cr, key))
                .append("input", this.toBsonValue(cr))), calls(key));
    }

    @Override
    public MqlMap<T> merge(final MqlMap<? extends T> other) {
        Assertions.notNull("other", other);
        return new MqlExpression<>(ast("$mergeObjects", other), calls(other));
    }

    @Override
    public MqlArray<MqlEntry<T>> entries() {
        return newMqlExpression(ast("$objectToArray"), calls());
    }

    @Override
    public <R extends MqlValue> MqlMap<R> asMap(
            final Function<? super T, ? extends MqlEntry<? extends R>> mapper) {
        Assertions.notNull("mapper", mapper);
        return asMapInternal(mapper, calls());
    }

    <R extends MqlValue> MqlMap<R> asMapInternal(final Function<? super T, ? extends MqlEntry<? extends R>> mapper, final int written) {
        MqlExpression<MqlEntry<? extends R>> array = mapInternal(mapper, 0);
        return newMqlExpression(array.astWrapped("$arrayToObject"), written);
    }

    // The conversion returns this node, as upstream. It adds no count and creates no node.
    @SuppressWarnings("unchecked")
    @Override
    public <Q extends MqlValue> MqlMap<Q> asMap() {
        return (MqlMap<Q>) this;
    }

    // The conversion returns this node, as upstream. It adds no count and creates no node.
    @SuppressWarnings("unchecked")
    @Override
    public <R extends MqlDocument> R asDocument() {
        return (R) this;
    }
}
