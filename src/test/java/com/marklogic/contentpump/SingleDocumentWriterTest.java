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
package com.marklogic.contentpump;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;

import org.apache.commons.io.FileUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.junit.After;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;

import com.marklogic.mapreduce.ContentType;
import com.marklogic.mapreduce.DocumentURI;
import com.marklogic.mapreduce.MarkLogicDocument;

/**
 * Unit tests for the path-traversal fix in {@link SingleDocumentWriter}
 * (MLE-33527, CWE-22: mlcp export writes files outside
 * -output_file_path when a document URI contains ".." segments). Uses
 * real local temp directories (LocalFileSystem) but no live MarkLogic
 * server.
 */
public class SingleDocumentWriterTest {

    private File outDir;
    private File outsideSentinel;
    private Configuration conf;

    @Before
    public void setUp() throws IOException {
        outDir = Files.createTempDirectory("mlcp-sdw-test-out").toFile();
        // A file in outDir's parent, standing in for an arbitrary file
        // elsewhere on the export host. Named after outDir's own unique
        // name to avoid colliding with a concurrent/leftover test run.
        outsideSentinel = new File(outDir.getParentFile(),
            outDir.getName() + "-sentinel.txt");
        FileUtils.writeStringToFile(outsideSentinel,
            "PRISTINE-SENTINEL-DO-NOT-OVERWRITE", "UTF-8");
        conf = new Configuration();
    }

    @After
    public void tearDown() throws IOException {
        FileUtils.deleteDirectory(outDir);
        FileUtils.deleteQuietly(outsideSentinel);
    }

    @Test
    public void escapingUriDoesNotOverwriteFileOutsideOutputDir()
            throws Exception {
        // relative traversal count doesn't matter -- any amount of ".."
        // that walks above outDir must be rejected
        String uri = "/../" + outsideSentinel.getName();
        write(uri, "ATTACKER-CONTROLLED-CONTENT");

        assertEquals("PRISTINE-SENTINEL-DO-NOT-OVERWRITE",
            FileUtils.readFileToString(outsideSentinel, "UTF-8"));
        assertFalse("no file should be created anywhere under outDir "
            + "for an escaping URI",
            new File(outDir, outsideSentinel.getName()).exists());
    }

    @Test
    public void deeplyEscapingUriDoesNotEscapeOutputDir() throws Exception {
        // Target the test's own unique sentinel instead of a shared,
        // fixed path, whose pre-existing state is outside our control.
        String uri = "/../../../../../../../../" + outsideSentinel.getName();
        write(uri, "ATTACKER-CONTROLLED-CONTENT");

        assertEquals("PRISTINE-SENTINEL-DO-NOT-OVERWRITE",
            FileUtils.readFileToString(outsideSentinel, "UTF-8"));
    }

    @Test
    public void legitimateNestedUriIsExportedInsideOutputDir()
            throws Exception {
        write("/reports/quarterly.txt", "BENIGN-CONTROL");

        File expected = new File(outDir, "reports/quarterly.txt");
        assertTrue(expected.exists());
        assertEquals("BENIGN-CONTROL",
            FileUtils.readFileToString(expected, "UTF-8"));
    }

    @Test
    public void dotDotThatStaysInsideOutputDirStillWorks() throws Exception {
        // "/a/../b/ok.txt" normalizes to "/b/ok.txt", which is still
        // inside outDir -- the fix must not break this legitimate,
        // documented directory-step behavior.
        write("/a/../b/ok.txt", "STILL-FINE");

        File expected = new File(outDir, "b/ok.txt");
        assertTrue(expected.exists());
        assertEquals("STILL-FINE",
            FileUtils.readFileToString(expected, "UTF-8"));
        assertFalse(new File(outDir, "a").exists());
    }

    @Test
    public void symlinkInsideOutputDirCannotEscapeViaLexicallyContainedUri()
            throws Exception {
        // A pre-existing symlink inside outDir pointing elsewhere can
        // make a lexically-contained URI resolve outside outDir once
        // java.io.File follows the link (CWE-59). Skip if symlinks are
        // unsupported in this environment.
        File externalDir =
            Files.createTempDirectory("mlcp-sdw-test-external").toFile();
        File externalSentinel = new File(externalDir, "sentinel.txt");
        FileUtils.writeStringToFile(externalSentinel,
            "PRISTINE-EXTERNAL-SENTINEL-DO-NOT-OVERWRITE", "UTF-8");
        File linkInsideOutDir = new File(outDir, "linked");
        try {
            java.nio.file.Files.createSymbolicLink(
                linkInsideOutDir.toPath(), externalDir.toPath());
        } catch (UnsupportedOperationException | IOException e) {
            Assume.assumeNoException(
                "symlinks are not supported in this test environment", e);
            return;
        }

        try {
            // Lexically contained within outDir, but the symlink
            // actually targets externalDir.
            write("/linked/sentinel.txt", "ATTACKER-CONTROLLED-CONTENT");

            assertEquals(
                "write through a symlink must not reach the external "
                + "target outside -output_file_path",
                "PRISTINE-EXTERNAL-SENTINEL-DO-NOT-OVERWRITE",
                FileUtils.readFileToString(externalSentinel, "UTF-8"));
        } finally {
            // Delete the symlink itself before cleaning up externalDir;
            // commons-io's deleteDirectory() doesn't follow symlinks,
            // but this keeps cleanup independent of that detail.
            FileUtils.deleteQuietly(linkInsideOutDir);
            FileUtils.deleteDirectory(externalDir);
        }
    }

    private void write(String uriStr, String text) throws Exception {
        SingleDocumentWriter writer =
            new SingleDocumentWriter(new Path(outDir.getAbsolutePath()), conf);
        DocumentURI uri = new DocumentURI(uriStr);
        MarkLogicDocument doc = mock(MarkLogicDocument.class);
        when(doc.getContentType()).thenReturn(ContentType.TEXT);
        when(doc.getContentAsText()).thenReturn(new Text(text));
        writer.write(uri, doc);
    }
}
