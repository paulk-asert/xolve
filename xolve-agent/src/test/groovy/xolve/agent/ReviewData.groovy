/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package xolve.agent

import org.apache.parquet.conf.PlainParquetConfiguration
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.io.LocalOutputFile
import org.apache.parquet.schema.MessageTypeParser
import xolve.io.SalesData

import java.nio.file.Files
import java.nio.file.Path
import java.time.LocalDate

/**
 * Customer reviews for the sales data's categories and regions, written from templates with a
 * fixed seed: mostly praise and ordinary gripes, plus two patterns to be found, garden hoses that
 * leak (mostly in region 3) and books damaged in delivery (mostly in region 5).
 */
class ReviewData {
    static final Map<String, List<String>> PRAISE = [
        books  : ['A gripping read, finished it in two evenings', 'Beautiful hardcover edition, great gift', 'Clear writing and helpful diagrams'],
        games  : ['Our family plays it every weekend', 'Easy to learn and very replayable', 'Great components and artwork'],
        garden : ['The planter boxes look lovely on the deck', 'Sturdy shears that stay sharp', 'The seed kit sprouted within a week'],
        kitchen: ['The pan heats evenly and cleans easily', 'Knives are sharp and well balanced', 'The blender crushes ice with no trouble'],
        music  : ['Warm sound and a solid build', 'The strings stay in tune well', 'Great value starter keyboard'],
        outdoor: ['The tent kept us dry in heavy rain', 'Light backpack with comfortable straps', 'The camp stove boils water fast'],
        toys   : ['My kids love the building set', 'Bright colours and safe materials', 'The puzzle kept everyone busy for hours'],
    ]
    static final Map<String, List<String>> GRIPES = [
        books  : ['The print is smaller than expected', 'The cover scuffs easily', 'Shipping took two weeks'],
        games  : ['The rules are confusing at first', 'One card was missing from the box', 'Too long for a weeknight'],
        garden : ['The trowel handle feels flimsy', 'Seeds took longer to germinate than promised', 'The gloves run small'],
        kitchen: ['The lid does not fit tightly', 'The blender is very loud', 'The non-stick coating scratched after a month'],
        music  : ['The case is not padded', 'The pedal squeaks', 'The manual is hard to follow'],
        outdoor: ['The zip sticks on the tent', 'The stove is hard to light in wind', 'The chair is lower than it looks'],
        toys   : ['Some pieces are too small for toddlers', 'The batteries were not included', 'The paint chipped quickly'],
    ]
    /** the patterns: [category, region where they concentrate, texts] */
    static final List<List> PATTERNS = [
        ['garden', 3, ['The garden hose split and leaked after a week', 'Water leaks at the hose connector every time', 'The hose burst at the seam on the first use', 'Leaking hose, sprayed water everywhere at the tap']],
        ['books', 5, ['The book arrived with a crushed spine and torn pages', 'Damaged in delivery, the box was soaked and the pages wrinkled', 'Pages were bent and the cover was torn when it arrived', 'The parcel was crushed and the book inside was damaged']],
    ]

    static Path write(Path file, int count = 1500, long seed = 11) {
        if (Files.exists(file)) return file
        Files.createDirectories(file.parent)
        def type = MessageTypeParser.parseMessageType('''message reviews { required int32 id; required int32 region; required binary category (UTF8);
            required int32 stars; required int32 reviewed_on (DATE); required binary text (UTF8); }''')
        def factory = new SimpleGroupFactory(type)
        def rnd = new Random(seed)
        def start = LocalDate.of(2026, 9, 1)
        ExampleParquetWriter.builder(new LocalOutputFile(file)).withConf(new PlainParquetConfiguration()).withType(type).build().withCloseable { w ->
            for (int i = 0; i < count; i++) {
                String cat = SalesData.CATEGORIES[rnd.nextInt(SalesData.CATEGORIES.size())]
                int region = rnd.nextInt(8)
                String text
                int stars
                def pattern = PATTERNS.find { it[0] == cat }
                double roll = rnd.nextDouble()
                // a pattern's complaint: often in its region, rarely elsewhere
                if (pattern && roll < (region == pattern[1] ? 0.55 : 0.04)) {
                    text = (pattern[2] as List<String>)[rnd.nextInt(4)]; stars = 1 + rnd.nextInt(2)
                } else if (roll < 0.35) {
                    text = GRIPES[cat][rnd.nextInt(3)]; stars = 2 + rnd.nextInt(2)
                } else {
                    text = PRAISE[cat][rnd.nextInt(3)]; stars = 4 + rnd.nextInt(2)
                }
                w.write(factory.newGroup().append('id', i).append('region', region).append('category', cat).append('stars', stars)
                        .append('reviewed_on', (int) start.plusDays(rnd.nextInt(90)).toEpochDay()).append('text', text))
            }
        }
        file
    }
}
