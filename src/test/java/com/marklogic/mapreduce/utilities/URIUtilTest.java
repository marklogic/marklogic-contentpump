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
        assertEscapesBothModes("/../../../../../../../../tmp/evil.txt");
    }

    @Test
    public void rejectsTraversalWithoutLeadingSlash() {
        assertEscapesBothModes("../../etc/passwd");
    }

    @Test
    public void rejectsTraversalThatExactlyReachesParentOfBase() {
        // "/work/out" + "/.." -> "/work", which is NOT inside "/work/out"
        assertEscapesBothModes("/..");
    }

    @Test
    public void allowsNestedDirectorySteps() throws IOException {
        assertResolvesBothModes("/reports/quarterly.txt",
            "/work/out/reports/quarterly.txt");
    }

    @Test
    public void allowsRelativeChildPath() throws IOException {
        assertResolvesBothModes("reports/quarterly.txt",
            "/work/out/reports/quarterly.txt");
    }

    @Test
    public void allowsDotDotThatStaysInsideBase() throws IOException {
        // "/a/../b/ok.txt" normalizes to "/b/ok.txt", which is still under baseDir
        assertResolvesBothModes("/a/../b/ok.txt", "/work/out/b/ok.txt");
    }

    @Test
    public void allowsChildPathEqualToBase() throws IOException {
        assertResolvesBothModes("/", OUT_DIR);
    }

    @Test
    public void rejectsTraversalHiddenAfterLegitimateSegments() {
        // starts legitimate, then walks all the way back out and beyond
        assertEscapesBothModes("/reports/../../../../../../etc/passwd");
    }

    @Test
    public void rejectsBackslashDisguisedTraversal() {
        // '\' acts as a separator on Windows, so "..\" must be rejected,
        // but only when the Windows-aware check applies: a literal '\'
        // is an ordinary Unix filename character.
        assertEscapes("/..\\sentinel.txt", true);
    }

    @Test
    public void allowsLiteralBackslashInNonEscapingSegment() throws IOException {
        // A literal '\' is a valid Unix filename character and must be
        // preserved in the returned path, not converted to a separator,
        // when the Windows-aware check does not apply.
        String resolved = URIUtil.resolveContainedPath(OUT_DIR, "/a\\b.txt", false);
        assertEquals("/work/out/a\\b.txt", resolved);
    }

    @Test
    public void distinctBackslashAndForwardSlashUrisResolveToDifferentPaths()
            throws IOException {
        String withBackslash = URIUtil.resolveContainedPath(OUT_DIR, "/a\\b.txt", false);
        String withForwardSlash = URIUtil.resolveContainedPath(OUT_DIR, "/a/b.txt", false);
        assertFalse("a\\b.txt and a/b.txt are different files and must not "
            + "collide onto the same resolved path",
            withBackslash.equals(withForwardSlash));
    }

    @Test
    public void baseDirWithLiteralBackslashIsPreserved() throws IOException {
        // The base dir (-output_file_path) must not be mangled either.
        String resolved = URIUtil.resolveContainedPath("/tmp/export\\out", "/doc.txt", false);
        assertEquals("/tmp/export\\out/doc.txt", resolved);
    }

    @Test
    public void rejectsMixedSeparatorHiddenTraversalAdjacentToBase()
            throws IOException {
        // Split on '/' only, this is two literal segments: "a\b"
        // (pushed as one opaque blob) and the real ".." (which pops
        // that whole blob), leaving "..\sentinel.txt" -- itself not
        // an exact ".." match -- pushed directly on top of baseDir.
        // On a real Windows host the backslash in that trailing blob
        // is not inert: CreateFile reparses it as a separator, so the
        // ".." hidden inside pops baseDir itself, landing one level
        // above it. Confirmed by actually creating the file on a
        // Windows host and reading back its OS-resolved location.
        try {
            String resolved = URIUtil.resolveContainedPath(
                "C:/work/out", "/a\\b/../..\\sentinel.txt", true);
            fail("Expected an IOException but resolved to: " + resolved);
        } catch (IOException expected) {
            // expected
        }
    }

    @Test
    public void allowsMixedSeparatorHiddenDotDotWithSurvivingShieldSegment()
            throws IOException {
        // Unlike the case above, "a" survives the literal collapse
        // (no preceding real ".." consumes it), so it absorbs the
        // hidden ".." inside the trailing "..\evil.txt" blob once
        // Windows reinterprets the backslash as a separator. This
        // must still be allowed: it never actually escapes baseDir.
        // Positive control for the Windows-aware check itself.
        String resolved = URIUtil.resolveContainedPath(
            "C:/work/out", "/a/..\\evil.txt", true);
        assertEquals("C:/work/out/a/..\\evil.txt", resolved);
    }

    @Test
    public void rejectsMixedSeparatorTraversalHiddenInOneSegment() {
        // Only one '/' separates baseDir from the rest here, so
        // under '/'-only splitting this is just two literal segments
        // ("a\b" and "..\..\..\sentinel.txt") with no visible ".."
        // at all -- a naive literal-only check would see this as
        // fully contained. Under Windows reinterpretation, "a\b" is
        // 2 real pushes but there are 3 hidden ".." pops, netting one
        // level above baseDir.
        try {
            String resolved = URIUtil.resolveContainedPath(
                "C:/work/out", "/a\\b/..\\..\\..\\sentinel.txt", true);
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
        // past the base. Only applies when the Windows-aware check runs.
        assertEscapes("/a/../.. /sentinel.txt", true);
    }

    @Test
    public void rejectsLiteralTrailingSpaceSegmentImmediatelyBeforeRealDotDot() {
        // A literal ".. " segment followed immediately by a real ".."
        // must still be rejected: on a Windows host, both components
        // collapse as parent references, resolving outside baseDir,
        // even though a literal (Unix) reading alone would stay inside
        // it. If the literal ".." consumes/erases the adjacent ".. "
        // token before the Windows-aware check runs, this escape is
        // missed.
        assertEscapes("/.. /../evil.txt", true);
    }

    @Test
    public void rejectsLiteralTrailingSpaceSegmentBeforeRealDotDotAfterLegitimateSegment() {
        // Same hidden-escape shape as above, but with a legitimate
        // segment first so the literal ".. " isn't the first segment
        // after baseDir.
        assertEscapes("/a/.. /../b/x.txt", true);
    }

    @Test
    public void allowsLiteralTrailingSpaceSegmentThatDoesNotEscape() throws IOException {
        // A directory literally named ".. " is valid on Unix and must be
        // preserved as-is, not collapsed into a ".." traversal, when it
        // doesn't actually walk outside the base -- regardless of whether
        // the Windows-aware check runs, since popping "a" still lands
        // inside baseDir either way.
        assertResolvesBothModes("/a/.. /report.txt", "/work/out/a/.. /report.txt");
    }

    @Test
    public void allowsLiteralTrailingSpaceSegmentDirectlyUnderBaseWithoutWindowsChecks()
            throws IOException {
        // A ".. " segment directly under baseDir (no intervening
        // directory to absorb the pop) is still a valid literal Unix
        // name and must be preserved when the Windows-aware check does
        // not apply (e.g. writing through a non-Windows-local target).
        String resolved = URIUtil.resolveContainedPath(OUT_DIR, "/.. /report.txt", false);
        assertEquals("/work/out/.. /report.txt", resolved);
    }

    @Test
    public void rejectsLiteralTrailingSpaceSegmentDirectlyUnderBaseWithWindowsChecks() {
        // Same input as above, but with the Windows-aware check enabled:
        // Windows would strip the trailing space and interpret ".. " as
        // a parent reference, popping baseDir itself and landing one
        // level above it -- so this must be rejected when writing
        // through actual Windows path semantics.
        assertEscapes("/.. /report.txt", true);
    }

    @Test
    public void allowsLiteralTrailingSpaceSegmentInBaseDir() throws IOException {
        // The base dir (-output_file_path) itself may legitimately
        // contain a ".. " directory component; it must not be collapsed,
        // and stays contained in both modes since the base's own
        // Windows-aware normalization collapses the same way.
        String withChecks = URIUtil.resolveContainedPath(
            "/tmp/export/.. /out", "/doc.txt", true);
        String withoutChecks = URIUtil.resolveContainedPath(
            "/tmp/export/.. /out", "/doc.txt", false);
        assertEquals("/tmp/export/.. /out/doc.txt", withChecks);
        assertEquals("/tmp/export/.. /out/doc.txt", withoutChecks);
    }

    @Test
    public void allowsRootBaseDir() throws IOException {
        // With -output_file_path "/", the prefix check must not become
        // "//" (which no normalized path could ever start with) and
        // incorrectly reject every legitimate document.
        String resolved = URIUtil.resolveContainedPath("/", "/reports/quarterly.txt", true);
        assertEquals("/reports/quarterly.txt", resolved);
    }

    private static void assertEscapes(String childPath, boolean checkWindowsPathVariants) {
        try {
            String resolved = URIUtil.resolveContainedPath(OUT_DIR, childPath,
                checkWindowsPathVariants);
            fail("Expected an IOException for escaping child path \"" + childPath +
                "\" but it resolved to: " + resolved);
        } catch (IOException expected) {
            assertTrue(expected.getMessage().contains(childPath));
        }
    }

    private static void assertEscapesBothModes(String childPath) {
        assertEscapes(childPath, true);
        assertEscapes(childPath, false);
    }

    private static void assertResolvesBothModes(String childPath, String expected)
            throws IOException {
        assertEquals(expected, URIUtil.resolveContainedPath(OUT_DIR, childPath, true));
        assertEquals(expected, URIUtil.resolveContainedPath(OUT_DIR, childPath, false));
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
