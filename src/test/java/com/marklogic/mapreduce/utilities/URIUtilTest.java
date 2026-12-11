/*
 * Copyright (c) 2011-2026 Progress Software Corporation and/or its subsidiaries or affiliates. All Rights Reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.marklogic.mapreduce.utilities;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.IOException;

import org.junit.Test;

/**
 * Unit tests for the path-traversal containment checks: mlcp export
 * must not write files outside -output_file_path when a document URI
 * contains ".." segments. Pure path-math, no filesystem I/O or live
 * server required.
 */
public class URIUtilTest {

    private static final String OUT_DIR = "/work/out";

    // -- resolveContainedPath: used by SingleDocumentWriter (document export) --

    @Test
    public void rejectsSimpleTraversal() {
        assertEscapes("/../../../../../../../../tmp/evil.txt");
    }

    @Test
    public void rejectsTraversalWithoutLeadingSlash() {
        assertEscapes("../../etc/passwd");
    }

    @Test
    public void rejectsTraversalThatExactlyReachesParentOfBase() {
        // "/work/out" + "/.." -> "/work", which is NOT inside "/work/out"
        assertEscapes("/..");
    }

    @Test
    public void allowsNestedDirectorySteps() throws IOException {
        String resolved = URIUtil.resolveContainedPath(OUT_DIR, "/reports/quarterly.txt");
        assertEquals("/work/out/reports/quarterly.txt", resolved);
    }

    @Test
    public void allowsRelativeChildPath() throws IOException {
        String resolved = URIUtil.resolveContainedPath(OUT_DIR, "reports/quarterly.txt");
        assertEquals("/work/out/reports/quarterly.txt", resolved);
    }

    @Test
    public void allowsDotDotThatStaysInsideBase() throws IOException {
        // "/a/../b/ok.txt" normalizes to "/b/ok.txt", which is still under baseDir
        String resolved = URIUtil.resolveContainedPath(OUT_DIR, "/a/../b/ok.txt");
        assertEquals("/work/out/b/ok.txt", resolved);
    }

    @Test
    public void allowsChildPathEqualToBase() throws IOException {
        String resolved = URIUtil.resolveContainedPath(OUT_DIR, "/");
        assertEquals(OUT_DIR, resolved);
    }

    @Test
    public void rejectsTraversalHiddenAfterLegitimateSegments() {
        // starts legitimate, then walks all the way back out and beyond
        assertEscapes("/reports/../../../../../../etc/passwd");
    }

    @Test
    public void rejectsBackslashDisguisedTraversal() {
        // '\' acts as a separator on Windows, so "..\" must be rejected too.
        assertEscapes("/..\\sentinel.txt");
    }

    @Test
    public void allowsLiteralBackslashInNonEscapingSegment() throws IOException {
        // A literal '\' is a valid Unix filename character and must be
        // preserved in the returned path, not converted to a separator.
        String resolved = URIUtil.resolveContainedPath(OUT_DIR, "/a\\b.txt");
        assertEquals("/work/out/a\\b.txt", resolved);
    }

    @Test
    public void distinctBackslashAndForwardSlashUrisResolveToDifferentPaths()
            throws IOException {
        String withBackslash = URIUtil.resolveContainedPath(OUT_DIR, "/a\\b.txt");
        String withForwardSlash = URIUtil.resolveContainedPath(OUT_DIR, "/a/b.txt");
        assertFalse("a\\b.txt and a/b.txt are different files and must not "
            + "collide onto the same resolved path",
            withBackslash.equals(withForwardSlash));
    }

    @Test
    public void baseDirWithLiteralBackslashIsPreserved() throws IOException {
        // The base dir (-output_file_path) must not be mangled either.
        String resolved = URIUtil.resolveContainedPath("/tmp/export\\out", "/doc.txt");
        assertEquals("/tmp/export\\out/doc.txt", resolved);
    }

    @Test
    public void rejectsMixedSeparatorTraversalHiddenInOneSegment() {
        // "..\sentinel.txt" is one opaque '/'-split segment (no escape
        // seen here), but if later re-split on '\' too (e.g. Windows),
        // it becomes its own ".." that walks back out of the base.
        try {
            String resolved = URIUtil.resolveContainedPath(
                "C:/work/out", "/a\\b/../..\\sentinel.txt");
            fail("Expected an IOException but resolved to: " + resolved);
        } catch (IOException expected) {
            // expected
        }
    }

    @Test
    public void rejectsDotDotWithTrailingSpaceTraversal() {
        // Windows strips a trailing space from a path component, so
        // ".. " (e.g. decoded from "%2e%2e%20") behaves like "..": the
        // real ".." pops "a", then the disguised ".. " pops one more,
        // past the base.
        assertEscapes("/a/../.. /sentinel.txt");
    }

    @Test
    public void allowsRootBaseDir() throws IOException {
        // With -output_file_path "/", the prefix check must not become
        // "//" (which no normalized path could ever start with) and
        // incorrectly reject every legitimate document.
        String resolved = URIUtil.resolveContainedPath("/", "/reports/quarterly.txt");
        assertEquals("/reports/quarterly.txt", resolved);
    }

    private static void assertEscapes(String childPath) {
        try {
            String resolved = URIUtil.resolveContainedPath(OUT_DIR, childPath);
            fail("Expected an IOException for escaping child path \"" + childPath +
                "\" but it resolved to: " + resolved);
        } catch (IOException expected) {
            assertTrue(expected.getMessage().contains(childPath));
        }
    }

    // -- sanitizeZipEntryName: used by OutputArchive / ArchiveWriter (archive export) --

    @Test
    public void zipEntryRejectsTraversalAboveArchiveRoot() {
        assertZipEntryEscapes("/../../../../../../../../tmp/evil.txt");
    }

    @Test
    public void zipEntryRejectsSingleDotDot() {
        assertZipEntryEscapes("..");
    }

    @Test
    public void zipEntryAllowsNestedDirectorySteps() throws IOException {
        // Must round-trip byte-for-byte: used verbatim as the re-imported URI.
        assertEquals("/reports/quarterly.txt",
            URIUtil.sanitizeZipEntryName("/reports/quarterly.txt"));
    }

    @Test
    public void zipEntryAllowsDotDotThatStaysInsideRoot() throws IOException {
        // Validates only; doesn't escape, so returned unchanged (not collapsed).
        assertEquals("/a/../b/ok.txt",
            URIUtil.sanitizeZipEntryName("/a/../b/ok.txt"));
    }

    @Test
    public void zipEntryPreservesSchemeAndAuthority() throws IOException {
        // A URL-like URI's "//" after the scheme must not be collapsed.
        assertEquals("https://example.org/doc.xml",
            URIUtil.sanitizeZipEntryName("https://example.org/doc.xml"));
    }

    @Test
    public void zipEntryPreservesRepeatedSlashes() throws IOException {
        // A doubled "/" is part of the URI's identity and must not collapse.
        assertEquals("/a//doc.xml",
            URIUtil.sanitizeZipEntryName("/a//doc.xml"));
    }

    @Test
    public void zipEntryRejectsEscapeDisguisedBehindScheme() {
        assertZipEntryEscapes("https://example.org/../../../../etc/passwd");
    }

    @Test
    public void zipEntryRejectsBackslashDisguisedTraversal() {
        // Some unzip tools treat '\' as a separator, so this must be rejected too.
        assertZipEntryEscapes("/a/..\\..\\..\\sentinel.txt");
    }

    @Test
    public void zipEntryRejectsDotDotWithTrailingSpaceTraversal() {
        // ".. " behaves like ".." once Windows strips the trailing space.
        assertZipEntryEscapes("/a/../.. /sentinel.txt");
    }

    @Test
    public void zipEntryPreservesLiteralBackslashInNonEscapingName() throws IOException {
        assertEquals("/a\\b.xml", URIUtil.sanitizeZipEntryName("/a\\b.xml"));
    }

    private static void assertZipEntryEscapes(String uri) {
        try {
            String resolved = URIUtil.sanitizeZipEntryName(uri);
            fail("Expected an IOException for escaping uri \"" + uri +
                "\" but it resolved to: " + resolved);
        } catch (IOException expected) {
            assertTrue(expected.getMessage().contains(uri));
        }
    }
}
