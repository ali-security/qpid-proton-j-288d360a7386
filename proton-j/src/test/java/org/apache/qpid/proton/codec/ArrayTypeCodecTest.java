/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.qpid.proton.codec;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.IOException;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.apache.qpid.proton.amqp.DescribedType;
import org.apache.qpid.proton.amqp.Symbol;
import org.apache.qpid.proton.amqp.UnsignedInteger;
import org.apache.qpid.proton.amqp.UnsignedLong;
import org.junit.Test;
import org.mockito.Mockito;

/**
 * Test decoding of AMQP Array types
 */
public class ArrayTypeCodecTest extends CodecTestSupport {

    private final int LARGE_ARRAY_SIZE = 2048;
    private final int SMALL_ARRAY_SIZE = 32;

    @Test
    public void testArrayOfPrimitiveBooleanObjects() throws IOException {
        final int size = 10;

        boolean[] source = new boolean[size];
        for (int i = 0; i < size; ++i) {
            source[i] = i % 2 == 0;
        }

        encoder.writeArray(source);

        buffer.clear();

        Object result = decoder.readObject(buffer);
        assertNotNull(result);
        assertTrue(result.getClass().isArray());
        assertTrue(result.getClass().getComponentType().isPrimitive());

        boolean[] array = (boolean[]) result;
        assertEquals(size, array.length);

        for (int i = 0; i < size; ++i) {
            assertEquals(source[i], array[i]);
        }
    }

    @Test
    public void testZeroSizedArrayOfPrimitiveBooleanObjects() throws IOException {
        boolean[] source = new boolean[0];

        encoder.writeArray(source);

        buffer.clear();

        Object result = decoder.readObject();
        assertNotNull(result);
        assertTrue(result.getClass().isArray());
        assertTrue(result.getClass().getComponentType().isPrimitive());

        boolean[] array = (boolean[]) result;
        assertEquals(source.length, array.length);
    }

    @Test
    public void testArrayOfBooleanObjects() throws IOException {
        final int size = 10;

        Boolean[] source = new Boolean[size];
        for (int i = 0; i < size; ++i) {
            source[i] = i % 2 == 0;
        }

        encoder.writeArray(source);

        buffer.clear();

        Object result = decoder.readObject();
        assertNotNull(result);
        assertTrue(result.getClass().isArray());
        assertTrue(result.getClass().getComponentType().isPrimitive());

        boolean[] array = (boolean[]) result;
        assertEquals(size, array.length);

        for (int i = 0; i < size; ++i) {
            assertEquals(source[i], array[i]);
        }
    }

    @Test
    public void testZeroSizedArrayOfBooleanObjects() throws IOException {
        Boolean[] source = new Boolean[0];

        encoder.writeArray(source);

        buffer.clear();

        Object result = decoder.readObject();
        assertNotNull(result);
        assertTrue(result.getClass().isArray());
        assertTrue(result.getClass().getComponentType().isPrimitive());

        boolean[] array = (boolean[]) result;
        assertEquals(source.length, array.length);
    }

    @Test
    public void testDecodeSmallBooleanArray() throws IOException {
        doTestDecodeBooleanArrayType(SMALL_ARRAY_SIZE);
    }

    @Test
    public void testDecodeLargeBooleanArray() throws IOException {
        doTestDecodeBooleanArrayType(LARGE_ARRAY_SIZE);
    }

    private void doTestDecodeBooleanArrayType(int size) throws IOException {
        boolean[] source = new boolean[size];
        for (int i = 0; i < size; ++i) {
            source[i] = i % 2 == 0;
        }

        encoder.writeArray(source);

        buffer.clear();

        Object result = decoder.readObject();
        assertNotNull(result);
        assertTrue(result.getClass().isArray());
        assertTrue(result.getClass().getComponentType().isPrimitive());

        boolean[] array = (boolean[]) result;
        assertEquals(size, array.length);

        for (int i = 0; i < size; ++i) {
            assertEquals(source[i], array[i]);
        }
    }

    @Test
    public void testDecodeSmallSymbolArray() throws IOException {
        doTestDecodeSymbolArrayType(SMALL_ARRAY_SIZE);
    }

    @Test
    public void testDecodeLargeSymbolArray() throws IOException {
        doTestDecodeSymbolArrayType(LARGE_ARRAY_SIZE);
    }

    private void doTestDecodeSymbolArrayType(int size) throws IOException {
        Symbol[] source = new Symbol[size];
        for (int i = 0; i < size; ++i) {
            source[i] = Symbol.valueOf("test->" + i);
        }

        encoder.writeArray(source);

        buffer.clear();

        Object result = decoder.readObject();
        assertNotNull(result);
        assertTrue(result.getClass().isArray());

        Symbol[] array = (Symbol[]) result;
        assertEquals(size, array.length);

        for (int i = 0; i < size; ++i) {
            assertEquals(source[i], array[i]);
        }
    }

    @Test
    public void testDecodeSmallUUIDArray() throws IOException {
        doTestDecodeUUDIArrayType(SMALL_ARRAY_SIZE);
    }

    @Test
    public void testDecodeLargeUUDIArray() throws IOException {
        doTestDecodeUUDIArrayType(LARGE_ARRAY_SIZE);
    }

    private void doTestDecodeUUDIArrayType(int size) throws IOException {
        UUID[] source = new UUID[size];
        for (int i = 0; i < size; ++i) {
            source[i] = UUID.randomUUID();
        }

        encoder.writeArray(source);

        buffer.clear();

        Object result = decoder.readObject();
        assertNotNull(result);
        assertTrue(result.getClass().isArray());

        UUID[] array = (UUID[]) result;
        assertEquals(size, array.length);

        for (int i = 0; i < size; ++i) {
            assertEquals(source[i], array[i]);
        }
    }

    @SuppressWarnings({ "rawtypes", "unchecked" })
    @Test
    public void testArrayOfListsOfUUIDs() throws IOException {
        ArrayList<UUID>[] source = new ArrayList[2];
        for (int i = 0; i < source.length; ++i) {
            source[i] = new ArrayList<UUID>(3);
            source[i].add(UUID.randomUUID());
            source[i].add(UUID.randomUUID());
            source[i].add(UUID.randomUUID());
        }

        encoder.writeArray(source);

        buffer.clear();

        Object result = decoder.readObject();
        assertNotNull(result);
        assertTrue(result.getClass().isArray());

        List[] list = (List[]) result;
        assertEquals(source.length, list.length);

        for (int i = 0; i < list.length; ++i) {
            assertEquals(source[i], list[i]);
        }
    }

    @SuppressWarnings({ "rawtypes", "unchecked" })
    @Test
    public void testArrayOfMApsOfStringToUUIDs() throws IOException {
        Map<String, UUID>[] source = new LinkedHashMap[2];
        for (int i = 0; i < source.length; ++i) {
            source[i] = new LinkedHashMap<String, UUID>();
            source[i].put("1", UUID.randomUUID());
            source[i].put("2", UUID.randomUUID());
            source[i].put("3", UUID.randomUUID());
        }

        encoder.writeArray(source);

        buffer.clear();

        Object result = decoder.readObject();
        assertNotNull(result);
        assertTrue(result.getClass().isArray());

        Map[] map = (Map[]) result;
        assertEquals(source.length, map.length);

        for (int i = 0; i < map.length; ++i) {
            assertEquals(source[i], map[i]);
        }
    }

    @Test
    public void testEncodeSmallBooleanArrayReservesSpaceForPayload() throws IOException {
        doTestEncodeBooleanArrayTypeReservation(SMALL_ARRAY_SIZE);
    }

    @Test
    public void testEncodeLargeBooleanArrayReservesSpaceForPayload() throws IOException {
        doTestEncodeBooleanArrayTypeReservation(LARGE_ARRAY_SIZE);
    }

    private void doTestEncodeBooleanArrayTypeReservation(int size) throws IOException {
        boolean[] source = new boolean[size];
        for (int i = 0; i < size; ++i) {
            source[i] = i % 2 == 0;
        }

        WritableBuffer writable = new WritableBuffer.ByteBufferWrapper(this.buffer);
        WritableBuffer spy = Mockito.spy(writable);

        encoder.setByteBuffer(spy);
        encoder.writeArray(source);

        // Check that the ArrayType tries to reserve space, actual encoding size not computed here.
        Mockito.verify(spy).ensureRemaining(Mockito.anyInt());
    }

    @Test
    public void testDecodeBooleanArrayExplicitlyFalse0() throws Throwable {
        Object decoded = doDecodeBooleanArrayTrueFalseOnlyTestImpl(true, 0, false);
        assertNotNull(decoded);
        assertTrue(decoded.getClass().isArray());
        assertEquals(boolean.class, decoded.getClass().getComponentType());
        assertArrayEquals(new boolean[0], (boolean[]) decoded);
    }

    @Test
    public void testDecodeBooleanArrayExplicitlyFalse0Array32() throws Throwable {
        Object decoded = doDecodeBooleanArrayTrueFalseOnlyTestImpl(false, 0, false);
        assertNotNull(decoded);
        assertTrue(decoded.getClass().isArray());
        assertEquals(boolean.class, decoded.getClass().getComponentType());
        assertArrayEquals(new boolean[0], (boolean[]) decoded);
    }

    @Test
    public void testDecodeBooleanArrayExplicitlyFalse255() throws Throwable {
        try {
            doDecodeBooleanArrayTrueFalseOnlyTestImpl(true, 255, false);
            fail("Expected exception");
        } catch (DecodeException e) {
            // expected
        }
    }

    @Test
    public void testDecodeBooleanArrayExplicitlyFalse255WhenAllowed() throws Throwable {
        doDecodeBooleanArrayTrueFalseOnlyWhenAllowedTestImpl(true, 255, false);
    }

    @Test
    public void testDecodeBooleanArrayExplicitlyFalse255Array32() throws Throwable {
        try {
            doDecodeBooleanArrayTrueFalseOnlyTestImpl(false, 255, false);
            fail("Expected exception");
        } catch (DecodeException e) {
            // expected
        }
    }

    @Test
    public void testDecodeBooleanArrayExplicitlyFalse255Array32WhenAllowed() throws Throwable {
        doDecodeBooleanArrayTrueFalseOnlyWhenAllowedTestImpl(false, 255, false);
    }

    @Test
    public void testDecodeBooleanArrayExplicitlyFalse256() throws Throwable {
        try {
            doDecodeBooleanArrayTrueFalseOnlyTestImpl(false, 256, false);
            fail("Expected exception");
        } catch (DecodeException e) {
            // expected
        }
    }

    @Test
    public void testDecodeBooleanArrayExplicitlyFalse256WhenAllowed() throws Throwable {
        doDecodeBooleanArrayTrueFalseOnlyWhenAllowedTestImpl(false, 256, false);
    }

    @Test
    public void testDecodeBooleanArrayExplicitlyFalse384() throws Throwable {
        try {
            doDecodeBooleanArrayTrueFalseOnlyTestImpl(false, 384, false);
            fail("Expected exception");
        } catch (DecodeException e) {
            // expected
        }
    }

    @Test
    public void testDecodeBooleanArrayExplicitlyTrue0() throws Throwable {
        Object decoded = doDecodeBooleanArrayTrueFalseOnlyTestImpl(true, 0, true);
        assertNotNull(decoded);
        assertTrue(decoded.getClass().isArray());
        assertEquals(boolean.class, decoded.getClass().getComponentType());
        assertArrayEquals(new boolean[0], (boolean[]) decoded);
    }

    @Test
    public void testDecodeBooleanArrayExplicitlyTrue0Array32() throws Throwable {
        Object decoded = doDecodeBooleanArrayTrueFalseOnlyTestImpl(false, 0, true);
        assertNotNull(decoded);
        assertTrue(decoded.getClass().isArray());
        assertEquals(boolean.class, decoded.getClass().getComponentType());
        assertArrayEquals(new boolean[0], (boolean[]) decoded);
    }

    @Test
    public void testDecodeBooleanArrayExplicitlyTrue10() throws Throwable {
        try {
            doDecodeBooleanArrayTrueFalseOnlyTestImpl(true, 10, true);
            fail("Expected exception");
        } catch (DecodeException e) {
            // expected
        }
    }

    @Test
    public void testDecodeBooleanArrayExplicitlyTrue10WhenAllowed() throws Throwable {
        doDecodeBooleanArrayTrueFalseOnlyWhenAllowedTestImpl(true, 10, true);
    }

    @Test
    public void testDecodeBooleanArrayExplicitlyTrue10Array32() throws Throwable {
        try {
            doDecodeBooleanArrayTrueFalseOnlyTestImpl(false, 10, true);
            fail("Expected exception");
        } catch (DecodeException e) {
            // expected
        }
    }

    @Test
    public void testDecodeBooleanArrayExplicitlyTrue10Array32WhenAllowed() throws Throwable {
        doDecodeBooleanArrayTrueFalseOnlyWhenAllowedTestImpl(false, 10, true);
    }

    @Test
    public void testDecodeBooleanArrayExplicitlyTrue255() throws Throwable {
        try {
            doDecodeBooleanArrayTrueFalseOnlyTestImpl(true, 255, true);
            fail("Expected exception");
        } catch (DecodeException e) {
            // expected
        }
    }

    @Test
    public void testDecodeBooleanArrayExplicitlyTrue255WhenAllowed() throws Throwable {
        doDecodeBooleanArrayTrueFalseOnlyWhenAllowedTestImpl(true, 255, true);
    }

    @Test
    public void testDecodeBooleanArrayExplicitlyTrue255Array32() throws Throwable {
        try {
            doDecodeBooleanArrayTrueFalseOnlyTestImpl(false, 255, true);
            fail("Expected exception");
        } catch (DecodeException e) {
            // expected
        }
    }

    @Test
    public void testDecodeBooleanArrayExplicitlyTrue255Array32WhenAllowed() throws Throwable {
        doDecodeBooleanArrayTrueFalseOnlyWhenAllowedTestImpl(false, 255, true);
    }

    @Test
    public void testDecodeBooleanArrayExplicitlyTrue256() throws Throwable {
        try {
            doDecodeBooleanArrayTrueFalseOnlyTestImpl(false, 256, true);
            fail("Expected exception");
        } catch (DecodeException e) {
            // expected
        }
    }

    @Test
    public void testDecodeBooleanArrayExplicitlyTrue256WhenAllowed() throws Throwable {
        doDecodeBooleanArrayTrueFalseOnlyWhenAllowedTestImpl(false, 256, true);
    }

    @Test
    public void testDecodeBooleanArrayExplicitlyTrue384() throws Throwable {
        try {
            doDecodeBooleanArrayTrueFalseOnlyTestImpl(false, 384, true);
            fail("Expected exception");
        } catch (DecodeException e) {
            // expected
        }
    }

    private void doDecodeBooleanArrayTrueFalseOnlyWhenAllowedTestImpl(boolean array8, final int count, final boolean type) throws Throwable {
        decoder.setZeroWidthArrayElementLimit(count);
        Object decoded = doDecodeBooleanArrayTrueFalseOnlyTestImpl(array8, count, type);
        assertNotNull(decoded);
        assertTrue(decoded.getClass().isArray());
        assertEquals(boolean.class, decoded.getClass().getComponentType());

        final boolean[] expected = new boolean[count];
        Arrays.fill(expected, type);

        assertArrayEquals(expected, (boolean[]) decoded);
    }

    private Object doDecodeBooleanArrayTrueFalseOnlyTestImpl(boolean array8, final int count, final boolean type) throws Exception {
        if (array8) {
            assertTrue("Cant encode boolean-true/boolean-false array8 with count > 255", count <= 255);
        }

        int encodingWidth = array8 ? 1 : 4;
        int arrayPayloadSize = encodingWidth + 1; // variable width for element count + byte type descriptor
        int expectedEncodedArraySize = 1 + encodingWidth + arrayPayloadSize; // array type code + variable width for
                                                                             // array size + other encoded payload
        // Write the array encoding code, array size, and element count
        if (array8) {
            buffer.put((byte) 0xE0); // 'array8' type descriptor code
            buffer.put((byte) arrayPayloadSize);
            buffer.put((byte) count);
        } else {
            buffer.put((byte) 0xF0); // 'array32' type descriptor code
            buffer.putInt(arrayPayloadSize);
            buffer.putInt(count);
        }
        // Write the type descriptor
        buffer.put(type ? (byte) EncodingCodes.BOOLEAN_TRUE : EncodingCodes.BOOLEAN_FALSE);

        assertEquals(expectedEncodedArraySize, buffer.position());

        buffer.flip();

        return decoder.readObject();
    }

    @Test
    public void testDecodeULongArrayExplicitlyUlong0Only0() throws Throwable {
        Object decoded = doDecodeULongArrayUlong0OnlyTestImpl(true, 0);
        assertNotNull(decoded);
        assertTrue(decoded.getClass().isArray());
        assertEquals(UnsignedLong.class, decoded.getClass().getComponentType());
        assertArrayEquals(new UnsignedLong[0], (UnsignedLong[]) decoded);
    }

    @Test
    public void testDecodeULongArrayExplicitlyUlong0Only0Array32() throws Throwable {
        Object decoded = doDecodeULongArrayUlong0OnlyTestImpl(false, 0);
        assertNotNull(decoded);
        assertTrue(decoded.getClass().isArray());
        assertEquals(UnsignedLong.class, decoded.getClass().getComponentType());
        assertArrayEquals(new UnsignedLong[0], (UnsignedLong[]) decoded);
    }

    @Test
    public void testDecodeULongArrayExplicitlyUlong0Only255() throws Throwable {
        try {
            doDecodeULongArrayUlong0OnlyTestImpl(true, 255);
            fail("Expected exception");
        } catch (DecodeException e) {
            // expected
        }
    }

    @Test
    public void testDecodeULongArrayExplicitlyUlong0Only255WhenAllowed() throws Throwable {
        doDecodeULongArrayUlong0OnlyWhenAllowedTestImpl(true, 255);
    }

    @Test
    public void testDecodeULongArrayExplicitlyUlong0Only255Array32() throws Throwable {
        try {
            doDecodeULongArrayUlong0OnlyTestImpl(false, 255);
            fail("Expected exception");
        } catch (DecodeException e) {
            // expected
        }
    }

    @Test
    public void testDecodeULongArrayExplicitlyUlong0Only255Array32WhenAllowed() throws Throwable {
        doDecodeULongArrayUlong0OnlyWhenAllowedTestImpl(false, 255);
    }

    @Test
    public void testDecodeULongArrayExplicitlyUlong0Only256() throws Throwable {
        try {
            doDecodeULongArrayUlong0OnlyTestImpl(false, 256);
            fail("Expected exception");
        } catch (DecodeException e) {
            // expected
        }
    }

    @Test
    public void testDecodeULongArrayExplicitlyUlong0Only256WhenAllowed() throws Throwable {
        doDecodeULongArrayUlong0OnlyWhenAllowedTestImpl(false, 256);
    }

    @Test
    public void testDecodeULongArrayExplicitlyUlong0Only384() throws Throwable {
        try {
            doDecodeULongArrayUlong0OnlyTestImpl(false, 384);
            fail("Expected exception");
        } catch (DecodeException e) {
            // expected
        }
    }

    @Test
    public void testDecodeULongArrayExplicitlyUlong0Only384WhenAllowed() throws Throwable {
        doDecodeULongArrayUlong0OnlyWhenAllowedTestImpl(false, 256);
    }

    private Object doDecodeULongArrayUlong0OnlyTestImpl(final boolean array8, final int count) throws Exception {
        if (array8) {
            assertTrue("Cant encode ulong0 array8 with count > 255", count <= 255);
        }

        int encodingWidth = array8 ? 1 : 4;
        int arrayPayloadSize = encodingWidth + 1; // variable width for element count + byte type descriptor
        int expectedEncodedArraySize = 1 + encodingWidth + arrayPayloadSize; // array type code + variable width for
                                                                             // array size + other encoded payload
        // Write the array encoding code, array size, and element count
        if (array8) {
            buffer.put((byte) 0xE0); // 'array8' type descriptor code
            buffer.put((byte) arrayPayloadSize);
            buffer.put((byte) count);
        } else {
            buffer.put((byte) 0xF0); // 'array32' type descriptor code
            buffer.putInt(arrayPayloadSize);
            buffer.putInt(count);
        }

        buffer.put((byte) 0x44); // 'ulong0' type descriptor code

        assertEquals(expectedEncodedArraySize, buffer.position());

        buffer.flip();

        return decoder.readObject();
    }

    private void doDecodeULongArrayUlong0OnlyWhenAllowedTestImpl(final boolean array8, final int count) throws Exception {
        decoder.setZeroWidthArrayElementLimit(count);
        Object decoded = doDecodeULongArrayUlong0OnlyTestImpl(array8, count);

        assertNotNull(decoded);
        assertTrue(decoded.getClass().isArray());
        assertEquals(UnsignedLong.class, decoded.getClass().getComponentType());

        UnsignedLong[] expected = new UnsignedLong[count];
        for (int i = 0; i < count; i++) {
            expected[i] = UnsignedLong.ZERO;
        }
        assertArrayEquals(expected, (UnsignedLong[]) decoded);
    }

    @Test
    public void testDecodeUIntArrayExplicitlyUInt0Only0() throws Throwable {
        Object decoded = doDecodeUIntArrayUInt0OnlyTestImpl(true, 0);
        assertNotNull(decoded);
        assertTrue(decoded.getClass().isArray());
        assertEquals(UnsignedInteger.class, decoded.getClass().getComponentType());
        assertArrayEquals(new UnsignedInteger[0], (UnsignedInteger[]) decoded);
    }

    @Test
    public void testDecodeUIntArrayExplicitlyUInt0Only0Array32() throws Throwable {
        Object decoded = doDecodeUIntArrayUInt0OnlyTestImpl(false, 0);
        assertNotNull(decoded);
        assertTrue(decoded.getClass().isArray());
        assertEquals(UnsignedInteger.class, decoded.getClass().getComponentType());
        assertArrayEquals(new UnsignedInteger[0], (UnsignedInteger[]) decoded);
    }

    @Test
    public void testDecodeUIntArrayExplicitlyUInt0Only255() throws Throwable {
        try {
            doDecodeUIntArrayUInt0OnlyTestImpl(true, 255);
            fail("Expected exception");
        } catch (DecodeException e) {
            // expected
        }
    }

    @Test
    public void testDecodeUIntArrayExplicitlyUInt0Only255WhenAllowed() throws Throwable {
        doDecodeUIntArrayUInt0OnlyWhenAllowedTestImpl(true, 255);
    }

    @Test
    public void testDecodeUIntArrayExplicitlyUInt0Only255Array32() throws Throwable {
        try {
            doDecodeUIntArrayUInt0OnlyTestImpl(false, 255);
            fail("Expected exception");
        } catch (DecodeException e) {
            // expected
        }
    }

    @Test
    public void testDecodeUIntArrayExplicitlyUInt0Only255Array32WhenAllowed() throws Throwable {
        doDecodeUIntArrayUInt0OnlyWhenAllowedTestImpl(false, 255);
    }

    @Test
    public void testDecodeUIntArrayExplicitlyUInt0Only256() throws Throwable {
        try {
            doDecodeUIntArrayUInt0OnlyTestImpl(false, 256);
            fail("Expected exception");
        } catch (DecodeException e) {
            // expected
        }
    }

    @Test
    public void testDecodeUIntArrayExplicitlyUInt0Only256WhenAllowed() throws Throwable {
        doDecodeUIntArrayUInt0OnlyWhenAllowedTestImpl(false, 256);
    }

    @Test
    public void testDecodeUIntArrayExplicitlyUInt0Only384() throws Throwable {
        try {
            doDecodeUIntArrayUInt0OnlyTestImpl(false, 384);
            fail("Expected exception");
        } catch (DecodeException e) {
            // expected
        }
    }

    @Test
    public void testDecodeUIntArrayExplicitlyUInt0Only384WhenAllowed() throws Throwable {
        doDecodeUIntArrayUInt0OnlyWhenAllowedTestImpl(false, 384);
    }

    private Object doDecodeUIntArrayUInt0OnlyTestImpl(final boolean array8, final int count) throws Exception {
        if (array8) {
            assertTrue("Cant encode uint0 array8 with count > 255", count <= 255);
        }

        int encodingWidth = array8 ? 1 : 4;
        int arrayPayloadSize = encodingWidth + 1; // variable width for element count + byte type descriptor
        int expectedEncodedArraySize = 1 + encodingWidth + arrayPayloadSize; // array type code + variable width for
                                                                             // array size + other encoded payload
        // Write the array encoding code, array size, and element count
        if (array8) {
            buffer.put((byte) 0xE0); // 'array8' type descriptor code
            buffer.put((byte) arrayPayloadSize);
            buffer.put((byte) count);
        } else {
            buffer.put((byte) 0xF0); // 'array32' type descriptor code
            buffer.putInt(arrayPayloadSize);
            buffer.putInt(count);
        }

        buffer.put((byte) 0x43); // 'uint0' type descriptor code

        assertEquals(expectedEncodedArraySize, buffer.position());

        buffer.flip();

        return decoder.readObject();
    }


    private void doDecodeUIntArrayUInt0OnlyWhenAllowedTestImpl(final boolean array8, final int count) throws Exception {
        decoder.setZeroWidthArrayElementLimit(count);
        Object decoded = doDecodeUIntArrayUInt0OnlyTestImpl(array8, count);

        assertNotNull(decoded);
        assertTrue(decoded.getClass().isArray());
        assertEquals(UnsignedInteger.class, decoded.getClass().getComponentType());

        UnsignedInteger[] expected = new UnsignedInteger[count];
        for (int i = 0; i < count; i++) {
            expected[i] = UnsignedInteger.ZERO;
        }
        assertArrayEquals(expected, (UnsignedInteger[]) decoded);
    }

    @Test
    public void testDecodeListArrayExplicitlyList0Only0() throws Throwable {
        Object decoded = doDecodeListArrayList0OnlyTestImpl(true, 0);
        assertNotNull(decoded);
        assertTrue(decoded.getClass().isArray());
        assertEquals(List.class, decoded.getClass().getComponentType());
        assertArrayEquals(new List[0], (List[]) decoded);
    }

    @Test
    public void testDecodeListArrayExplicitlyList0Only0Array32() throws Throwable {
        Object decoded = doDecodeListArrayList0OnlyTestImpl(false, 0);
        assertNotNull(decoded);
        assertTrue(decoded.getClass().isArray());
        assertEquals(List.class, decoded.getClass().getComponentType());
        assertArrayEquals(new ArrayList[0], (List[]) decoded);
    }

    @Test
    public void testDecodeListArrayExplicitlyList0Only254() throws Throwable {
        try {
            doDecodeListArrayList0OnlyTestImpl(true, 254);
            fail("Expected exception");
        } catch (DecodeException e) {
            assertEquals("Array element count 254 is specified to be greater than the allowed 0-width-element limit for arrays (0)", e.getMessage());
        }
    }

    @Test
    public void testDecodeListArrayExplicitlyList0Only254WhenAllowed() throws Throwable {
        doDecodeListArrayList0OnlyWhenAllowedTestImpl(true, 254);
    }

    @Test
    public void testDecodeListArrayExplicitlyList0Only254Array32() throws Throwable {
        try {
            doDecodeListArrayList0OnlyTestImpl(false, 254);
            fail("Expected exception");
        } catch (DecodeException e) {
            assertEquals("Array element count 254 is specified to be greater than the allowed 0-width-element limit for arrays (0)", e.getMessage());
        }
    }

    @Test
    public void testDecodeListArrayExplicitlyList0Only254Array32WhenAllowed() throws Throwable {
        doDecodeListArrayList0OnlyWhenAllowedTestImpl(false, 254);
    }

    @Test
    public void testDecodeListArrayExplicitlyList0Only255() throws Throwable {
        try {
            doDecodeListArrayList0OnlyTestImpl(true, 255);
            fail("Expected exception");
        } catch (DecodeException e) {
            // expected
        }
    }

    @Test
    public void testDecodeListArrayExplicitlyList0Only255WhenAllowed() throws Throwable {
        doDecodeListArrayList0OnlyWhenAllowedTestImpl(true, 255);
    }

    @Test
    public void testDecodeListArrayExplicitlyList0Only255Array32() throws Throwable {
        try {
            doDecodeListArrayList0OnlyTestImpl(false, 255);
            fail("Expected exception");
        } catch (DecodeException e) {
            // expected
        }
    }

    @Test
    public void testDecodeListArrayExplicitlyList0Only255Array32WhenAllowed() throws Throwable {
        doDecodeListArrayList0OnlyWhenAllowedTestImpl(false, 255);
    }

    @Test
    public void testDecodeListArrayExplicitlyList0Only384() throws Throwable {
        try {
            doDecodeListArrayList0OnlyTestImpl(false, 384);
            fail("Expected exception");
        } catch (DecodeException e) {
            // expected
        }
    }

    @Test
    public void testDecodeListArrayExplicitlyList0Only384WhenAllowed() throws Throwable {
        doDecodeListArrayList0OnlyWhenAllowedTestImpl(false, 384);
    }

    private void doDecodeListArrayList0OnlyWhenAllowedTestImpl(final boolean array8, final int count) throws Exception {
        decoder.setZeroWidthArrayElementLimit(count);
        Object decoded = doDecodeListArrayList0OnlyTestImpl(array8, count);

        assertNotNull(decoded);
        assertTrue(decoded.getClass().isArray());
        assertEquals(List.class, decoded.getClass().getComponentType());

        List<?>[] expected = new List<?>[count];
        for (int i = 0; i < count; i++) {
            expected[i] = Collections.emptyList();
        }

        assertArrayEquals(expected, (List<?>[]) decoded);
    }

    private Object doDecodeListArrayList0OnlyTestImpl(final boolean array8, final int count) throws Exception {
        if (array8) {
            assertTrue("Cant encode array8 of list0 with count > 255", count < 256);
        }

        int encodingWidth = array8 ? 1 : 4;
        int arrayPayloadSize = encodingWidth + 1; // variable width for element count + byte type descriptor
        int expectedEncodedArraySize = 1 + encodingWidth + arrayPayloadSize; // array type code + variable width for
                                                                             // array size + other encoded payload
        // Write the array encoding code, array size, and element count
        if (array8) {
            buffer.put((byte) 0xE0); // 'array8' type descriptor code
            buffer.put((byte) arrayPayloadSize);
            buffer.put((byte) count);
        } else {
            buffer.put((byte) 0xF0); // 'array32' type descriptor code
            buffer.putInt(arrayPayloadSize);
            buffer.putInt(count);
        }

        buffer.put((byte) 0x45); // 'list0' type descriptor code

        assertEquals(expectedEncodedArraySize, buffer.position());

        buffer.flip();

        return decoder.readObject();
    }

    @Test
    public void testDecodeNullArray0() throws Throwable {
        Object decoded = doDecodeNullArrayTestImpl(true, 0);
        assertNotNull(decoded);
        assertTrue(decoded.getClass().isArray());
        assertEquals(Void.class, decoded.getClass().getComponentType());
        assertArrayEquals(new Void[0], (Void[]) decoded);
    }

    @Test
    public void testDecodeNullArray0Array32() throws Throwable {
        Object decoded = doDecodeNullArrayTestImpl(false, 0);
        assertNotNull(decoded);
        assertTrue(decoded.getClass().isArray());
        assertEquals(Void.class, decoded.getClass().getComponentType());
        assertArrayEquals(new Void[0], (Void[]) decoded);
    }

    @Test
    public void testDecodeNullArray255() throws Throwable {
        try {
            doDecodeNullArrayTestImpl(true, 255);
            fail("Expected exception");
        } catch (DecodeException e) {
            // expected
        }
    }

    @Test
    public void testDecodeNullArray255WhenAllowed() throws Throwable {
        doDecodeNullArrayWhenAllowedTestImpl(true, 255);
    }

    @Test
    public void testDecodeNullArray255Array32() throws Throwable {
        try {
            doDecodeNullArrayTestImpl(false, 255);
            fail("Expected exception");
        } catch (DecodeException e) {
            // expected
        }
    }

    @Test
    public void testDecodeNullArray255Array32WhenAllowed() throws Throwable {
        doDecodeNullArrayWhenAllowedTestImpl(false, 255);
    }

    @Test
    public void testDecodeNullArray256() throws Throwable {
        try {
            doDecodeNullArrayTestImpl(false, 256);
            fail("Expected exception");
        } catch (DecodeException e) {
            // expected
        }
    }

    @Test
    public void testDecodeNullArray256WhenAllowed() throws Throwable {
        doDecodeNullArrayWhenAllowedTestImpl(false, 256);
    }

    @Test
    public void testDecodeNullArray384() throws Throwable {
        try {
            doDecodeNullArrayTestImpl(false, 384);
            fail("Expected exception");
        } catch (DecodeException e) {
            // expected
        }
    }

    @Test
    public void testDecodeNullArray384WhenAllowed() throws Throwable {
        doDecodeNullArrayWhenAllowedTestImpl(false, 384);
    }

    private void doDecodeNullArrayWhenAllowedTestImpl(boolean array8, final int count) throws Throwable {
        decoder.setZeroWidthArrayElementLimit(count);
        Object decoded = doDecodeNullArrayTestImpl(array8, count);
        assertNotNull(decoded);
        assertTrue(decoded.getClass().isArray());
        assertEquals(Void.class, decoded.getClass().getComponentType());

        final Void[] expected = new Void[count];

        assertArrayEquals(expected, (Void[]) decoded);
    }

    private Object doDecodeNullArrayTestImpl(final boolean array8, final int count) throws Exception {
        if (array8) {
            assertTrue("Cant encode null array8 with count > 255", count < 256);
        }

        int encodingWidth = array8 ? 1 : 4;
        int arrayPayloadSize = encodingWidth + 1; // variable width for element count + byte type descriptor
        int expectedEncodedArraySize = 1 + encodingWidth + arrayPayloadSize; // array type code + variable width for
                                                                             // array size + other encoded payload
        // Write the array encoding code, array size, and element count
        if (array8) {
            buffer.put((byte) 0xE0); // 'array8' type descriptor code
            buffer.put((byte) arrayPayloadSize);
            buffer.put((byte) count);
        } else {
            buffer.put((byte) 0xF0); // 'array32' type descriptor code
            buffer.putInt(arrayPayloadSize);
            buffer.putInt(count);
        }

        buffer.put((byte) 0x40); // 'null' type descriptor code

        assertEquals(expectedEncodedArraySize, buffer.position());

        buffer.flip();

        return decoder.readObject();
    }

    @Test
    public void testDecodeArrayOfDescribedExplicitTrue() throws IOException {
        final byte describedPrimitiveConstructorCode = (byte) EncodingCodes.BOOLEAN_TRUE;
        final Boolean described = Boolean.TRUE;
        final byte arrayType = EncodingCodes.ARRAY32;

        Object[] decoded = doDecodeArrayOfDescribedZeroWidthTestImpl(arrayType, describedPrimitiveConstructorCode);

        assertArrayOfDescribedTypeValues(decoded, described);
    }

    @Test
    public void testDecodeArrayOfDescribedExplicitTrueArray8() throws IOException {
        final byte describedPrimitiveConstructorCode = (byte) EncodingCodes.BOOLEAN_TRUE;
        final Boolean described = Boolean.TRUE;
        final byte arrayType = EncodingCodes.ARRAY8;

        Object[] decoded = doDecodeArrayOfDescribedZeroWidthTestImpl(arrayType, describedPrimitiveConstructorCode);

        assertArrayOfDescribedTypeValues(decoded, described);
    }

    @Test
    public void testDecodeArrayOfDescribedExplicitFalse() throws IOException {
        final byte describedPrimitiveConstructorCode = (byte) EncodingCodes.BOOLEAN_FALSE;
        final Boolean described = Boolean.FALSE;
        final byte arrayType = EncodingCodes.ARRAY32;

        Object[] decoded = doDecodeArrayOfDescribedZeroWidthTestImpl(arrayType, describedPrimitiveConstructorCode);

        assertArrayOfDescribedTypeValues(decoded, described);
    }

    @Test
    public void testDecodeArrayOfDescribedULong0() throws IOException {
        final byte describedPrimitiveConstructorCode = (byte) EncodingCodes.ULONG0;
        final UnsignedLong described = UnsignedLong.ZERO;
        final byte arrayType = EncodingCodes.ARRAY32;

        Object[] decoded = doDecodeArrayOfDescribedZeroWidthTestImpl(arrayType, describedPrimitiveConstructorCode);

        assertArrayOfDescribedTypeValues(decoded, described);
    }

    @Test
    public void testDecodeArrayOfDescribedUInt0() throws IOException {
        final byte describedPrimitiveConstructorCode = (byte) EncodingCodes.UINT0;
        final UnsignedInteger described = UnsignedInteger.ZERO;
        final byte arrayType = EncodingCodes.ARRAY32;

        Object[] decoded = doDecodeArrayOfDescribedZeroWidthTestImpl(arrayType, describedPrimitiveConstructorCode);

        assertArrayOfDescribedTypeValues(decoded, described);
    }

    @Test
    public void testDecodeArrayOfDescribedNull() throws IOException {
        final byte describedPrimitiveConstructorCode = (byte) EncodingCodes.NULL;
        final Object described = null;
        final byte arrayType = EncodingCodes.ARRAY32;

        Object[] decoded = doDecodeArrayOfDescribedZeroWidthTestImpl(arrayType, describedPrimitiveConstructorCode);

        assertArrayOfDescribedTypeValues(decoded, described);
    }

    @Test
    public void testDecodeArrayOfDescribedList0() throws IOException {
        final byte describedPrimitiveConstructorCode = (byte) EncodingCodes.LIST0;
        final List<Integer> described = new ArrayList<Integer>();
        final byte arrayType = EncodingCodes.ARRAY32;

        Object[] decoded = doDecodeArrayOfDescribedZeroWidthTestImpl(arrayType, describedPrimitiveConstructorCode);

        assertArrayOfDescribedTypeValues(decoded, described);
    }

    @Test
    public void testDecodeArrayOfDescribedNested() throws IOException {
        final byte describedPrimitiveConstructorCode = (byte) EncodingCodes.DESCRIBED_TYPE_INDICATOR;

        try {
            doDecodeArrayOfDescribedZeroWidthTestImpl(EncodingCodes.ARRAY32, describedPrimitiveConstructorCode);
            fail("Expected exception");
        } catch(DecodeException de) {
            assertEquals("DescribedType value encoding cannot be another DescribedType, must be a primitive type", de.getMessage());
        }

        buffer.clear();

        try {
            doDecodeArrayOfDescribedZeroWidthTestImpl(EncodingCodes.ARRAY8, describedPrimitiveConstructorCode);
            fail("Expected exception");
        } catch(DecodeException de) {
            assertEquals("DescribedType value encoding cannot be another DescribedType, must be a primitive type", de.getMessage());
        }
    }

    private Object[] doDecodeArrayOfDescribedZeroWidthTestImpl(final byte arrayTypeCode, final byte describedPrimitiveConstructorCode) {
        if (!(describedPrimitiveConstructorCode == EncodingCodes.BOOLEAN_TRUE
                || describedPrimitiveConstructorCode == EncodingCodes.BOOLEAN_FALSE
                || describedPrimitiveConstructorCode == EncodingCodes.UINT0
                || describedPrimitiveConstructorCode == EncodingCodes.ULONG0
                || describedPrimitiveConstructorCode == EncodingCodes.LIST0
                || describedPrimitiveConstructorCode == EncodingCodes.NULL
                || describedPrimitiveConstructorCode == EncodingCodes.DESCRIBED_TYPE_INDICATOR)) {
            throw new IllegalArgumentException("Expected a 0-width element encoding or described type indicator, got: "
                    + EncodingCodes.toString(describedPrimitiveConstructorCode));
        }

        if (arrayTypeCode == EncodingCodes.ARRAY32) {
            buffer.put(EncodingCodes.ARRAY32);
            buffer.putInt(4 + 1 + 1 + 1 + 10 + 1);  // Size
            buffer.putInt(2);  // Count
        } else {
            buffer.put(EncodingCodes.ARRAY8);
            buffer.put((byte) (1 + 1 + 1 + 1 + 10 + 1));  // Size
            buffer.put((byte) 2);  // Count
        }
        buffer.put((byte) 0); // Described Type Indicator
        buffer.put(EncodingCodes.SYM8); // sym8 type code for symbolic descriptor
        buffer.put((byte) 10); //symbol length
        buffer.put("DESCRIPTOR".getBytes(StandardCharsets.US_ASCII));
        buffer.put(describedPrimitiveConstructorCode); // ulong constructor type-code for described primitive
        // We dont populate any value bytes as we are expecting 0 length element constructors (or described type indicator to throw)

        byte[] expectedEncoding = new byte[buffer.position()];

        buffer.flip();

        buffer.get(expectedEncoding);
        assertEquals("Should have drained the encoder buffer contents", 0, buffer.remaining());

        buffer.flip();

        // First verify that it throws with the element limit default
        try {
            decoder.readObject();
            fail("Expected exception");
        } catch (DecodeException de) {
            // Expected
        }

        buffer.rewind();
        assertEquals("Should have expected buffer content remaining", expectedEncoding.length, buffer.remaining());

        // Now try again with permissive element limit
        decoder.setZeroWidthArrayElementLimit(2);

        Object o = decoder.readObject();
        assertNotNull(o);
        assertTrue(o.getClass().isArray());

        Object[] decoded = (Object[]) o;
        assertEquals(2, decoded.length);
        return decoded;
    }

    private void assertArrayOfDescribedTypeValues(Object[] decoded, final Object described) {
        assertTrue(decoded.length > 0);

        for (int i = 0; i < decoded.length; i++) {
            assertTrue(decoded[i] instanceof DescribedType);
            DescribedType dt = (DescribedType) decoded[i];
            assertEquals(Symbol.valueOf("DESCRIPTOR"), dt.getDescriptor());

            assertEquals(described, dt.getDescribed());
        }
    }

    @Test
    public void testDecodeIntegerArray() throws Exception {
        Object o = doDecodeIntegerArrayWithSpecificSizeCountTestImpl(false, 26, 6);
        assertDecodedIntegerArray(o);

        o = doDecodeIntegerArrayWithSpecificSizeCountTestImpl(true, 29, 6);
        assertDecodedIntegerArray(o);
    }

    private void assertDecodedIntegerArray(Object o) {
        assertNotNull(o);
        assertTrue(o.getClass().isArray());
        assertEquals(int.class, o.getClass().getComponentType());

        int[] array = (int[]) o;

        assertEquals(6, array.length);

        assertEquals(6, array[0]);
        assertEquals(5, array[1]);
        assertEquals(4, array[2]);
        assertEquals(3, array[3]);
        assertEquals(2, array[4]);
        assertEquals(1, array[5]);
    }

    @Test
    public void testDecodeThrowsWithSizeBeyondAvailable() throws Exception {
        try {
            doDecodeIntegerArrayWithSpecificSizeCountTestImpl(false, 26 + 1, 6);
            fail("Expected exception to be thrown");
        } catch (DecodeException de) {
            assertEquals("Array size 27 cant be more than remaining bytes 26", de.getMessage());
        }

        try {
            doDecodeIntegerArrayWithSpecificSizeCountTestImpl(true, 29 + 1, 6);
            fail("Expected exception to be thrown");
        } catch (DecodeException de) {
            assertEquals("Array size 30 cant be more than remaining bytes 29", de.getMessage());
        }
    }

    @Test
    public void testDecodeThrowsWithNegativeSize() throws Exception {
        try {
            doDecodeIntegerArrayWithSpecificSizeCountTestImpl(true, UnsignedInteger.MAX_VALUE.intValue(), 6);
            fail("Expected exception to be thrown");
        } catch (DecodeException de) {
            assertEquals("Array size -1 cant be negative", de.getMessage());
        }
    }

    @Test
    public void testDecodeThrowsWithNegativeCount() throws Exception {
        try {
            doDecodeIntegerArrayWithSpecificSizeCountTestImpl(true, 29, UnsignedInteger.MAX_VALUE.intValue());
            fail("Expected exception to be thrown");
        } catch (DecodeException de) {
            assertEquals("Array element count -1 cant be negative", de.getMessage());
        }
    }

    @Test
    public void testDecodeThrowsWithCountLargerThanSize() throws Exception {
        try {
            // Deliberately tries not to decode the full Array, so the 'remaining' checks dont foul
            doDecodeIntegerArrayWithSpecificSizeCountTestImpl(false, 2, 6);
            fail("Expected exception to be thrown");
        } catch (DecodeException de) {
            assertEquals("Array element count 6 is specified to be greater than the size of array (2)", de.getMessage());
        }

        try {
            // Deliberately tries not to decode the full Array, so the 'remaining' checks dont foul
            doDecodeIntegerArrayWithSpecificSizeCountTestImpl(true, 5, 6);
            fail("Expected exception to be thrown");
        } catch (DecodeException de) {
            assertEquals("Array element count 6 is specified to be greater than the size of array (5)", de.getMessage());
        }
    }

    private Object doDecodeIntegerArrayWithSpecificSizeCountTestImpl(final boolean array32, int size, int count) {
        ByteBuffer tmpBuf = ByteBuffer.allocate(1024);
        if (array32) {
            tmpBuf.put((byte) 0xF0); // Array32 primitive type constructor
            tmpBuf.putInt(size); // size
            tmpBuf.putInt(count); // count
        } else {
            tmpBuf.put((byte) 0xE0); // Array8 primitive type constructor
            tmpBuf.put((byte) size); // size
            tmpBuf.put((byte) count); // count
        }
        tmpBuf.put((byte) 0x71); // int constructor
        tmpBuf.putInt(6);
        tmpBuf.putInt(5);
        tmpBuf.putInt(4);
        tmpBuf.putInt(3);
        tmpBuf.putInt(2);
        tmpBuf.putInt(1);

        tmpBuf.flip();

        int oldLimit = tmpBuf.limit();

        decoder.setByteBuffer(tmpBuf);

        final Object decoded;
        try
        {
            decoded = decoder.readObject();
        }
        finally
        {
            assertEquals(oldLimit, tmpBuf.limit());
        }
        assertEquals(oldLimit, tmpBuf.position());

        return decoded;
    }

    @Test
    public void testDecodeArrayOverflowThrows() throws Exception {
        try {
            // Deliberately pass size for part Array, but count for full Array...will try to decode count, overflow
            doDecodeIntegerArrayWithSpecificSizeCountTestImpl(false, 22 - 4, 5);
            fail("Expected exception to be thrown");
        } catch (BufferUnderflowException bue) {
            // Expected
        }

        try {
            // Deliberately pass size for part Array, but count for full Array...will try to decode count, overflow
            doDecodeIntegerArrayWithSpecificSizeCountTestImpl(true, 25 - 4, 5);
            fail("Expected exception to be thrown");
        } catch (BufferUnderflowException bue) {
            // Expected
        }
    }

    @Test
    public void testDecodeArrayUnderflowThrows() throws Exception {
        try {
            // Deliberately pass size for full Array, but count for part Array...will try to decode count, underflow
            doDecodeIntegerArrayWithSpecificSizeCountTestImpl(false, 22, 5 - 1);
            fail("Expected exception to be thrown");
        } catch (DecodeException de) {
            assertEquals("Array incorrectly encoded, left 4 bytes from size indicated 22", de.getMessage());
        }

        try {
            // Deliberately pass size for full Array, but count for part Array...will try to decode count, underflow
            doDecodeIntegerArrayWithSpecificSizeCountTestImpl(true, 25, 5 - 1);
            fail("Expected exception to be thrown");
        } catch (DecodeException de) {
            assertEquals("Array incorrectly encoded, left 4 bytes from size indicated 25", de.getMessage());
        }
    }

    @Test
    public void testDecodeArrayFailsIfDepthLimitExceeded() throws Exception {
        final int depth = 2;
        decoder.setMaxDecodeDepth(1);

        final int width = 2;
        final int size = 10;
        Object[][] source = new Object[width][size];
        for (int i = 0; i < size; ++i) {
            source[0][i] = Short.valueOf((short) i);
            source[1][i] = Integer.valueOf(i);
        }

        encoder.writeObject(source);
        buffer.flip();
        buffer.mark();

        try {
            decoder.readObject();
            fail("Expected exception to be thrown");
        } catch (DecodeException de) {
            assertEquals("The nesting of types in the object being decoded exceeded the configured limit: 1", de.getMessage());
        }

        decoder.setMaxDecodeDepth(depth);
        buffer.reset();

        try {
            final Object result = decoder.readObject();

            assertNotNull(result);
            assertTrue(result.getClass().isArray());
            assertEquals(Object.class, result.getClass().getComponentType());

            Object[] decoded = (Object[]) result;
            assertEquals(width, decoded.length);

            assertTrue(decoded[0].getClass().isArray());
            assertEquals(short.class, decoded[0].getClass().getComponentType());

            assertTrue(decoded[1].getClass().isArray());
            assertEquals(int.class, decoded[1].getClass().getComponentType());
        } catch (Exception e) {
            fail("Should be able to read the array after depth configuration change");
        }
    }

    @Test
    public void testDecodeArrayOfListsOfListsFailsIfDepthLimitExceeded() throws Exception {
        decoder.setMaxDecodeDepth(1);

        List<List<?>> elementList = new ArrayList<>();
        elementList.add(Collections.emptyList());
        elementList.add(Collections.emptyList());
        elementList.add(Collections.emptyList());

        Object[] source = new Object[2];
        for (int i = 0; i < source.length; ++i) {
            source[i] = elementList;
        }

        encoder.writeArray(source);
        buffer.flip();
        buffer.mark();

        try {
            decoder.readObject();
            fail("Expected exception to be thrown");
        } catch (DecodeException de) {
            assertEquals("The nesting of types in the object being decoded exceeded the configured limit: 1", de.getMessage());
        }

        buffer.reset();
        decoder.setMaxDecodeDepth(2);

        try {
            decoder.readObject();
            fail("Expected exception to be thrown");
        } catch (DecodeException de) {
            assertEquals("The nesting of types in the object being decoded exceeded the configured limit: 2", de.getMessage());
        }

        buffer.reset();
        decoder.setMaxDecodeDepth(3);

        try {
            final Object result = decoder.readObject();

            assertNotNull(result);
            assertTrue(result.getClass().isArray());
        } catch (Exception e) {
            fail("Should be able to read the array after depth configuration change");
        }
    }

    @Test
    public void testDecodeArrayOfListsOfMapsFailsIfDepthLimitExceeded() throws Exception {
        decoder.setMaxDecodeDepth(1);

        List<Map<?, ?>> elementList = new ArrayList<>();
        elementList.add(Collections.emptyMap());
        elementList.add(Collections.emptyMap());
        elementList.add(Collections.emptyMap());

        Object[] source = new Object[2];
        for (int i = 0; i < source.length; ++i) {
            source[i] = elementList;
        }

        encoder.writeArray(source);
        buffer.flip();
        buffer.mark();

        try {
            decoder.readObject();
            fail("Expected exception to be thrown");
        } catch (DecodeException de) {
            assertEquals("The nesting of types in the object being decoded exceeded the configured limit: 1", de.getMessage());
        }

        buffer.reset();
        decoder.setMaxDecodeDepth(2);

        try {
            decoder.readObject();
            fail("Expected exception to be thrown");
        } catch (DecodeException de) {
            assertEquals("The nesting of types in the object being decoded exceeded the configured limit: 2", de.getMessage());
        }

        buffer.reset();
        decoder.setMaxDecodeDepth(3);

        try {
            final Object result = decoder.readObject();

            assertNotNull(result);
            assertTrue(result.getClass().isArray());
        } catch (Exception e) {
            fail("Should be able to read the array after depth configuration change");
        }
    }

    @Test
    public void testDecodingOfDeeplyNestedArrayOfArray32() throws Exception {
        doDecodingOfDeeplyNestedArrayOfArrayTestImpl(true, 10, true);
        doDecodingOfDeeplyNestedArrayOfArrayTestImpl(true, 10, false);
    }

    @Test
    public void testDecodingOfDeeplyNestedArrayOfArray8() throws Exception {
        doDecodingOfDeeplyNestedArrayOfArrayTestImpl(false, 10, true);
        doDecodingOfDeeplyNestedArrayOfArrayTestImpl(false, 10, false);
    }

    private void doDecodingOfDeeplyNestedArrayOfArrayTestImpl(final boolean array32, final int depth, boolean readObject) {
        ByteBuffer tmpBuf = buildNestedArraysBuffer(depth, array32);
        decoder.setByteBuffer(tmpBuf);

        decoder.setMaxDecodeDepth(depth - 1);

        try {
            if (readObject) {
                decoder.readObject();
            } else {
                decoder.readArray();
            }
            fail("Expected exception");
        } catch (DecodeException de) {
            assertEquals("The nesting of types in the object being decoded exceeded the configured limit: " + (depth - 1), de.getMessage());
            //expected
        }

        decoder.setMaxDecodeDepth(depth);
        tmpBuf.clear();

        final Object result;
        if (readObject) {
            result = decoder.readObject();
        } else {
            result = decoder.readArray();
        }

        assertTrue(result instanceof Object[]);
    }

    private ByteBuffer buildNestedArraysBuffer(final int levels, boolean array32)
    {
        final int encodingWith = array32 ? 4 : 1;
        final int totalEncodingSize = ((1 + (encodingWith * 2)) * levels) + 1; // Number of bytes for size + count + 1 byte for array type + 1 for element constructor, times levels
                                                                               // + 1 for final element type constructor (final array is empty)

        ByteBuffer tmpBuf = ByteBuffer.allocate(totalEncodingSize);

        int currentArraySize = totalEncodingSize - encodingWith - 1; // Size does not include its own type code and size itself

        if(!array32) {
            assertTrue("Cant encode array8 of this depth within 255 byte array size limit", currentArraySize < 256);
        }

        final byte arrayTypeCode = array32 ? EncodingCodes.ARRAY32 : EncodingCodes.ARRAY8;
        final int individualArrayBytes = 1 + (encodingWith * 2); // type code, then size, then count

        for (int i = 1; i <= levels; i++)
        {
            // Type code
            tmpBuf.put(arrayTypeCode);

            // Size
            if(array32) {
                tmpBuf.putInt(currentArraySize);
            } else {
                tmpBuf.put((byte) currentArraySize);
            }

            if(i < levels) {
                // Count (1 for all but last, the nested array value coming next)
                if(array32) {
                    tmpBuf.putInt(1);
                } else {
                    tmpBuf.put((byte) 1);
                }

                // Value will be written on next iteration

                // Update encoded array size for next iteration
                currentArraySize -= individualArrayBytes;
            } else {
                // Count (0 for the final empty array)
                if(array32) {
                    tmpBuf.putInt(0);
                } else {
                    tmpBuf.put((byte) 0);
                }
            }
        }

        assertEquals(encodingWith + 1, currentArraySize); // count of prior array + the final list0 type constructor below

        tmpBuf.put(EncodingCodes.LIST0);

        // Check we filled the buffer
        assertEquals(0, tmpBuf.remaining());

        tmpBuf.flip();

        return tmpBuf;
    }

    // Sealed non-breaking backport (CVE-2026-66273): the per-array 0-width element limit defaults to
    // 65535, and a cumulative budget per top-level decode stops stacked arrays, each within the
    // per-array limit, from amplifying allocation.

    private static final int DEFAULT_ZERO_WIDTH_ELEMENT_LIMIT = 65535;

    private static DecoderImpl createDefaultLimitDecoder(ByteBuffer buffer) {
        DecoderImpl defaultDecoder = new DecoderImpl();
        EncoderImpl defaultEncoder = new EncoderImpl(defaultDecoder);
        AMQPDefinedTypes.registerAllTypes(defaultDecoder, defaultEncoder);
        defaultDecoder.setByteBuffer(buffer);
        return defaultDecoder;
    }

    private static void putZeroWidthArray32(ByteBuffer buf, int count, byte elementConstructor) {
        buf.put(EncodingCodes.ARRAY32);
        buf.putInt(4 + 1); // Size: count + element constructor, 0-width elements have no value bytes
        buf.putInt(count);
        buf.put(elementConstructor);
    }

    @Test
    public void testDecodeListOfStackedZeroWidthArraysExceedingCumulativeLimitFails() throws IOException {
        final int arrays = 3;
        final int perArrayCount = 30000; // Each array is within the per-array limit, the total is not

        buffer.put(EncodingCodes.LIST32);
        buffer.putInt(4 + arrays * 10); // Size: count + the array32 encodings of 10 bytes each
        buffer.putInt(arrays);
        for (int i = 0; i < arrays; i++) {
            putZeroWidthArray32(buffer, perArrayCount, EncodingCodes.BOOLEAN_TRUE);
        }
        buffer.flip();

        DecoderImpl defaultDecoder = createDefaultLimitDecoder(buffer);
        assertEquals(DEFAULT_ZERO_WIDTH_ELEMENT_LIMIT, defaultDecoder.getZeroWidthArrayElementLimit());

        try {
            defaultDecoder.readObject();
            fail("Expected exception");
        } catch (DecodeException de) {
            assertEquals("Total 0-width array element count " + (arrays * perArrayCount)
                    + " in the object being decoded is greater than the allowed 0-width-element limit for arrays (65535)", de.getMessage());
        }

        // The budget is released once the failed top-level decode has unwound
        buffer.clear();
        putZeroWidthArray32(buffer, DEFAULT_ZERO_WIDTH_ELEMENT_LIMIT, EncodingCodes.BOOLEAN_TRUE);
        buffer.flip();

        Object decoded = defaultDecoder.readObject();
        assertNotNull(decoded);
        assertEquals(boolean.class, decoded.getClass().getComponentType());
        assertEquals(DEFAULT_ZERO_WIDTH_ELEMENT_LIMIT, ((boolean[]) decoded).length);
    }

    @Test
    public void testDecodeArrayOfStackedZeroWidthArraysExceedingCumulativeLimitFails() throws IOException {
        final int arrays = 3;
        final int perArrayCount = 30000; // Each inner array is within the per-array limit, the total is not

        buffer.put(EncodingCodes.ARRAY32);
        buffer.putInt(4 + 1 + arrays * 9); // Size: count + element constructor + inner arrays of 9 bytes each
        buffer.putInt(arrays);
        buffer.put(EncodingCodes.ARRAY32); // Element constructor shared by the inner arrays
        for (int i = 0; i < arrays; i++) {
            buffer.putInt(4 + 1); // Inner size: count + element constructor
            buffer.putInt(perArrayCount);
            buffer.put(EncodingCodes.ULONG0);
        }
        buffer.flip();

        DecoderImpl defaultDecoder = createDefaultLimitDecoder(buffer);

        try {
            defaultDecoder.readObject();
            fail("Expected exception");
        } catch (DecodeException de) {
            assertEquals("Total 0-width array element count " + (arrays * perArrayCount)
                    + " in the object being decoded is greater than the allowed 0-width-element limit for arrays (65535)", de.getMessage());
        }
    }

    @Test
    public void testDecodeZeroWidthArrayAtDefaultLimit() throws IOException {
        putZeroWidthArray32(buffer, DEFAULT_ZERO_WIDTH_ELEMENT_LIMIT, EncodingCodes.BOOLEAN_TRUE);
        buffer.flip();

        DecoderImpl defaultDecoder = createDefaultLimitDecoder(buffer);

        Object decoded = defaultDecoder.readObject();
        assertNotNull(decoded);
        assertTrue(decoded.getClass().isArray());
        assertEquals(boolean.class, decoded.getClass().getComponentType());

        boolean[] array = (boolean[]) decoded;
        assertEquals(DEFAULT_ZERO_WIDTH_ELEMENT_LIMIT, array.length);
        for (int i = 0; i < array.length; i++) {
            assertTrue(array[i]);
        }

        // One element over the per-array limit is rejected
        buffer.clear();
        putZeroWidthArray32(buffer, DEFAULT_ZERO_WIDTH_ELEMENT_LIMIT + 1, EncodingCodes.BOOLEAN_TRUE);
        buffer.flip();

        try {
            defaultDecoder.readObject();
            fail("Expected exception");
        } catch (DecodeException de) {
            assertEquals("Array element count 65536 is specified to be greater than the allowed 0-width-element limit for arrays (65535)", de.getMessage());
        }
    }

    @Test
    public void testZeroWidthElementBudgetResetsBetweenTopLevelDecodes() throws IOException {
        final int count = 40000; // Two of these exceed the limit in total, but they are separate decodes

        putZeroWidthArray32(buffer, count, EncodingCodes.NULL);
        putZeroWidthArray32(buffer, count, EncodingCodes.NULL);
        buffer.flip();

        DecoderImpl defaultDecoder = createDefaultLimitDecoder(buffer);

        for (int i = 0; i < 2; i++) {
            Object decoded = defaultDecoder.readObject();
            assertNotNull(decoded);
            assertTrue(decoded.getClass().isArray());
            assertEquals(count, ((Object[]) decoded).length);
        }

        assertFalse(buffer.hasRemaining());
    }
}
