/*
 * This file is part of spark.
 *
 *  Copyright (c) lucko (Luck) <luck@lucko.me>
 *  Copyright (c) contributors
 *
 *  This program is free software: you can redistribute it and/or modify
 *  it under the terms of the GNU General Public License as published by
 *  the Free Software Foundation, either version 3 of the License, or
 *  (at your option) any later version.
 *
 *  This program is distributed in the hope that it will be useful,
 *  but WITHOUT ANY WARRANTY; without even the implied warranty of
 *  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 *  GNU General Public License for more details.
 *
 *  You should have received a copy of the GNU General Public License
 *  along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */

package me.lucko.spark.deep.cli;

import me.lucko.spark.proto.SparkDeepProtos;
import me.lucko.spark.proto.SparkSamplerProtos;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertTrue;

public class HeapCliTest {

    @Test
    public void testSummaryWithAllocationCorrelationAndDiff(@TempDir Path dir) throws Exception {
        Path hprofA = dir.resolve("a.hprof");
        Files.write(hprofA, HprofAnalyzerTest.buildMiniDump());
        Path hprofB = dir.resolve("b.hprof");
        Files.write(hprofB, HprofAnalyzerTest.buildMiniDump());

        SparkDeepProtos.DeepProfileData deep = SparkDeepProtos.DeepProfileData.newBuilder()
                .setFormat("spark-deep")
                .setFormatVersion(1)
                .setMetadata(SparkDeepProtos.DeepMetadata.newBuilder()
                        .setMode("allocation")
                        .setSampleValueUnit("bytes")
                        .setAllocationLiveOnly(false)
                        .build())
                .addAllocClasses(SparkDeepProtos.AllocClass.newBuilder().setClassName("Node").setBytes(2_000_000L).setCount(1000).build())
                .addAllocClasses(SparkDeepProtos.AllocClass.newBuilder().setClassName("com.example.PluginData").setBytes(500_000L).setCount(50).build())
                .putClassSources("Node", "PluginX")
                .build();
        SparkSamplerProtos.SamplerData profile = SparkSamplerProtos.SamplerData.newBuilder()
                .setDeepProfile(deep)
                .putClassSources("Node", "PluginX")
                .build();
        Path profilePath = dir.resolve("alloc.sparkprofile");
        Files.write(profilePath, profile.toByteArray());

        Path json = dir.resolve("summary.json");
        Path md = dir.resolve("summary.md");
        HeapCli.run(new String[]{"heap", "summary", hprofA.toString(), "--top", "10",
                "--profile", profilePath.toString(), "--json", json.toString(), "--markdown", md.toString()});
        String jsonText = new String(Files.readAllBytes(json), StandardCharsets.UTF_8);
        String mdText = new String(Files.readAllBytes(md), StandardCharsets.UTF_8);
        assertTrue(jsonText.contains("\"schema\": \"spark-deep-heap/1\""), jsonText);
        assertTrue(jsonText.contains("\"alloc_bytes\": 2000000"), jsonText);
        assertTrue(jsonText.contains("\"heap_instances\": 3"), jsonText);
        assertTrue(jsonText.contains("\"source\": \"PluginX\""), jsonText);
        assertTrue(mdText.contains("Correlation with allocation profile"), mdText);
        assertTrue(mdText.contains("`Node`"), mdText);

        Path diffJson = dir.resolve("diff.json");
        Path diffMd = dir.resolve("diff.md");
        HeapCli.run(new String[]{"heap", "diff", hprofA.toString(), hprofB.toString(), "--top", "10",
                "--json", diffJson.toString(), "--markdown", diffMd.toString()});
        String diffText = new String(Files.readAllBytes(diffJson), StandardCharsets.UTF_8);
        assertTrue(diffText.contains("\"schema\": \"spark-deep-heap-diff/1\""), diffText);
        assertTrue(diffText.contains("\"delta\": 0"), diffText);
        String diffMdText = new String(Files.readAllBytes(diffMd), StandardCharsets.UTF_8);
        assertTrue(diffMdText.contains("# HPROF heap diff"), diffMdText);
    }
}
