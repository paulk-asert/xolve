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
package xolve.langchain4j

/** the other demos' twelve reviews: stars, text, whether it complains of delivery; and what each is about, by hand */
class DecisionReviews {
    static final List<List<Object>> REVIEWS = [
            [1, 'The parcel turned up two weeks late and the box was soaked.', true],
            [2, 'Tastes of cardboard, I will not buy it again.', false],
            [1, 'Courier left it at the wrong house, I had to chase it for days.', true],
            [3, 'Fine, but far too sweet for my liking.', false],
            [2, 'Tracking said delivered but nothing arrived.', true],
            [1, 'Way overpriced for such a small jar.', false],
            [2, 'Arrived on time but the lid was cracked.', false],
            [3, 'Shipping was slow, otherwise a good product.', true],
            [5, 'Fast delivery, lovely product!', false],
            [1, 'Smells odd and the colour is wrong.', false],
            [2, 'Still waiting for my order after a month.', true],
            [4, 'Good value, would recommend.', false]]
    static final List<List<String>> TOPICS = [['delivery'], ['taste'], ['delivery'], ['taste'], ['delivery'], ['price'],
                                              ['quality'], ['delivery'], ['delivery', 'quality'], ['quality'], ['delivery'], ['price']]
}
