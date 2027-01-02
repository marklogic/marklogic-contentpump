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

import java.io.IOException;
import java.net.URI;
import java.util.ArrayDeque;
import java.util.Deque;

import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.apache.hadoop.conf.Configuration;

import com.marklogic.mapreduce.DocumentURI;
import com.marklogic.mapreduce.MarkLogicConstants;

/**
 * Class containing utility functions for URI manipulations.
 * 
 * @author jchen
 */
public class URIUtil implements MarkLogicConstants {
    public static final Log LOG = LogFactory.getLog(URIUtil.class);

    /**
     * Apply URI replacement configuration option to a URI source string.  The
     * configuration option is a list of comma separated pairs of regex 
     * patterns and replacements.  Validation of the configuration is done at
     * command parsing time.
     * 
     * @param uriSource
     * @param conf
     * @return result URI string
     */
    public static String applyUriReplace(String uriSource, Configuration conf) {
        if (uriSource == null) return null;
        String[] uriReplace = conf.getStrings(OUTPUT_URI_REPLACE);
        if (uriReplace == null) return uriSource;
        for (int i = 0; i < uriReplace.length - 1; i += 2) {
            String replacement = uriReplace[i+1].trim();
            replacement = replacement.substring(1, replacement.length()-1);
            uriSource = uriSource.replaceAll(uriReplace[i], replacement);
        }
        return uriSource;
    }
    
    /**
     * Apply URI prefix and suffix configuration option to a URI source string.
     * 
     * @param uriSource
     * @param conf
     * @return result URI string
     */
    public static String applyPrefixSuffix(String uriSource, 
            Configuration conf) {
        if (uriSource == null) return null;
        String prefix = conf.get(OUTPUT_URI_PREFIX);
        String suffix = conf.get(OUTPUT_URI_SUFFIX);
        if (prefix == null && suffix == null) {
            return uriSource;
        }
        int len = uriSource.length() +
                (prefix != null ? prefix.length() : 0) +
                (suffix != null ? suffix.length() : 0);
        StringBuilder uriBuf = new StringBuilder(len);
        if (prefix != null) {
            uriBuf.append(prefix);
        }
        uriBuf.append(uriSource);
        if (suffix != null) {
            uriBuf.append(suffix);
        }
        return uriBuf.toString();
    }
    
    public static String getPathFromURI(DocumentURI uri)  {
        String uriStr = uri.getUri();
        try {
            URI child = new URI(uriStr);
            String childPath;
            if (child.isOpaque()) {
                childPath = child.getSchemeSpecificPart();
            } else {
                childPath = child.getPath();
            }
            return childPath;
        } catch (Exception ex) {
            LOG.warn("Error parsing URI " + uriStr + ".");
            return uriStr;
        }
    }

    /**
     * Resolves a document-URI-derived child path against a concrete base
     * output directory (e.g. -output_file_path), and verifies that the
     * result does not escape that directory. Purely lexical string
     * normalization, no filesystem I/O.
     *
     * @param baseDir concrete, non-root base output directory, using '/'
     *                as path separator
     * @param childPath path derived from a document URI; may be absolute
     *                  (leading '/') or relative, and may contain ".."
     *                  segments
     * @param checkWindowsPathVariants whether to additionally validate
     *                  containment as Windows would resolve the path
     *                  (e.g. treating a trailing-space segment as ".."),
     *                  on top of the unconditional literal check. Only
     *                  applicable when the resolved path will actually
     *                  be written through Windows path semantics; it
     *                  does not affect the returned path.
     * @return the normalized, safe absolute path string; always equal to
     *         or nested under the normalized form of baseDir
     * @throws IOException if the resolved path would escape baseDir
     */
    public static String resolveContainedPath(String baseDir,
            String childPath, boolean checkWindowsPathVariants)
            throws IOException {
        String normalizedBase = normalizeSlashPath(baseDir);
        String normalized = containedOrThrow(normalizedBase, childPath,
                baseDir, childPath);
        if (checkWindowsPathVariants) {
            String rawCombined = (childPath.length() > 0 && childPath.charAt(0) == '/') ?
                    baseDir + childPath : baseDir + "/" + childPath;
            String baseVariant = normalizeSlashPathWindowsAware(
                    baseDir.replace('\\', '/'));

            windowsAwareContainedOrThrow(baseVariant, rawCombined, baseDir, childPath);
            windowsAwareContainedOrThrow(baseVariant, normalized, baseDir, childPath);
        }
        return normalized;
    }

    private static void windowsAwareContainedOrThrow(String baseVariant,
            String candidate, String baseDirForMessage,
            String childPathForMessage) throws IOException {
        String variant = normalizeSlashPathWindowsAware(
                candidate.replace('\\', '/'));
        if (!isContained(baseVariant, variant)) {
            throw new IOException("Document URI resolves outside of " +
                "output path \"" + baseDirForMessage + "\": " +
                childPathForMessage);
        }
    }

    private static boolean isContained(String normalizedBase, String resolved) {
        if (resolved.equals(normalizedBase)) {
            return true;
        }
        // "/" + "/" would wrongly require a "//" prefix when base is root.
        String prefix = normalizedBase.equals("/") ?
                normalizedBase : normalizedBase + "/";
        return resolved.startsWith(prefix);
    }

    private static String containedOrThrow(String normalizedBase,
            String childPath, String baseDirForMessage,
            String childPathForMessage) throws IOException {
        String combined = (childPath.length() > 0 && childPath.charAt(0) == '/') ?
                normalizedBase + childPath : normalizedBase + "/" + childPath;
        String normalized = normalizeSlashPath(combined);
        if (!isContained(normalizedBase, normalized)) {
            throw new IOException("Document URI resolves outside of " +
                "output path \"" + baseDirForMessage + "\": " +
                childPathForMessage);
        }
        return normalized;
    }

    /**
     * Validates that a document URI is safe to use, unmodified, as a
     * ZipEntry name in an archive output. The URI is returned unchanged
     * -- it is not a filesystem path, so it may legitimately contain a
     * scheme or repeated '/' characters that must not be rewritten.
     *
     * @param uri raw document URI string, to be used directly as a
     *            ZipEntry name
     * @return {@code uri}, unchanged
     * @throws IOException if the URI would resolve above the archive root
     */
    public static String sanitizeZipEntryName(String uri) throws IOException {
        checkNoEscape(uri, uri);
        String slashOnly = uri.replace('\\', '/');
        checkNoEscape(slashOnly, uri, true);
        return uri;
    }

    /**
     * Simulates walking a '/'-separated path's segments, throwing if a
     * ".." would walk above the available depth (i.e. escape the root).
     */
    private static void checkNoEscape(String pathLike, String originalUri)
            throws IOException {
        checkNoEscape(pathLike, originalUri, false);
    }

    private static void checkNoEscape(String pathLike, String originalUri,
            boolean windowsAware) throws IOException {
        String[] parts = pathLike.split("/");
        Deque<String> depth = new ArrayDeque<String>();
        for (String part : parts) {
            String kind = windowsAware ? classifySegment(part) :
                    classifyLiteralSegment(part);
            if (kind == null) {
                depth.addLast(part);
            } else if ("..".equals(kind)) {
                if (depth.isEmpty()) {
                    throw new IOException("Document URI would escape the " +
                        "archive root: " + originalUri);
                }
                depth.removeLast();
            }
        }
    }

    /**
     * Classifies a path segment as "." or "..", matching only the
     * literal segment. Returns null for any other segment.
     */
    private static String classifyLiteralSegment(String part) {
        if (part.isEmpty() || ".".equals(part)) {
            return ".";
        }
        if ("..".equals(part)) {
            return "..";
        }
        return null;
    }

    /**
     * Classifies a path segment as "." or "..", also treating a
     * trailing-space variant (e.g. ".. ") as Windows does when
     * resolving a path. Returns null for an ordinary, non-special
     * segment.
     */
    private static String classifySegment(String part) {
        int end = part.length();
        while (end > 0 && part.charAt(end - 1) == ' ') {
            end--;
        }
        String stripped = part.substring(0, end);
        if (stripped.isEmpty() || ".".equals(stripped)) {
            return ".";
        }
        if ("..".equals(stripped)) {
            return "..";
        }
        return null;
    }

    /**
     * Lexically normalizes a '/'-separated path, collapsing "." and
     * ".." segments literally. A ".." above the root (or above the
     * first segment of a relative path) has no effect, pinning the
     * result at the root instead of escaping it. This is the form used
     * to materialize the actual returned/written path, so a segment
     * such as ".. " is preserved as an ordinary directory name -- only
     * {@link #normalizeSlashPathWindowsAware(String)} treats it as a
     * parent reference, for containment checking only.
     */
    private static String normalizeSlashPath(String path) {
        return walkSlashPath(path, false);
    }

    /**
     * Same as {@link #normalizeSlashPath(String)}, but also treats a
     * trailing-space segment (e.g. ".. ") as "..", the way Windows
     * resolves a path. Used only for an additional containment check,
     * never to materialize the returned/written path.
     */
    private static String normalizeSlashPathWindowsAware(String path) {
        return walkSlashPath(path, true);
    }

    private static String walkSlashPath(String path, boolean windowsAware) {
        boolean absolute = path.length() > 0 && path.charAt(0) == '/';
        String[] parts = path.split("/");
        Deque<String> stack = new ArrayDeque<String>();
        for (String part : parts) {
            String kind = windowsAware ? classifySegment(part) :
                    classifyLiteralSegment(part);
            if (kind == null) {
                stack.addLast(part);
            } else if ("..".equals(kind) && !stack.isEmpty()) {
                stack.removeLast();
            }
        }
        String joined = join(stack);
        return absolute ? "/" + joined : joined;
    }

    private static String join(Deque<String> stack) {
        StringBuilder sb = new StringBuilder();
        boolean first = true;
        for (String part : stack) {
            if (!first) {
                sb.append('/');
            }
            sb.append(part);
            first = false;
        }
        return sb.toString();
    }
}
