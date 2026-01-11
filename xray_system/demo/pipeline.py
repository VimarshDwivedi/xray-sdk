"""
X-Ray Demo: Competitor Discovery Pipeline

This demo shows how to integrate the X-Ray SDK into a real pipeline
that uses LLMs for keyword generation and relevance ranking.
"""

import time
import os
import json
import uuid
from typing import List, Dict, Optional
from dataclasses import dataclass

# Try to import Groq, but make it optional
try:
    from groq import Groq
    GROQ_AVAILABLE = True
except ImportError:
    GROQ_AVAILABLE = False
    print("Note: Groq not installed. Using mock LLM responses.")

# Import X-Ray SDK
from ..sdk import xray, StepType, DecisionState


# Configuration

GROQ_API_KEY = os.environ.get("GROQ_API_KEY")


# Data Models

@dataclass
class Candidate:
    """A product candidate for competitor analysis."""
    id: str
    name: str
    price: float
    category: str
    rating: float

    def __repr__(self):
        return f"{self.name} (${self.price})"

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "name": self.name,
            "price": self.price,
            "category": self.category,
            "rating": self.rating
        }


# LLM Component

class LlamaLLM:
    """
    LLM wrapper for Groq API (Llama 3.3 70B).
    Falls back to mock responses if Groq is not available.
    """

    def __init__(self):
        if GROQ_AVAILABLE and GROQ_API_KEY:
            self.client = Groq(api_key=GROQ_API_KEY)
            self.model = "llama-3.3-70b-versatile"
            self.use_mock = False
        else:
            self.client = None
            self.model = None
            self.use_mock = True
            if not GROQ_API_KEY:
                print("Warning: GROQ_API_KEY not set. Using mock LLM.")

    def generate_keywords(self, product_name: str) -> List[str]:
        """Generate search keywords for a product using LLM."""
        if self.use_mock:
            return self._mock_keywords(product_name)

        prompt = f"""
        You are an SEO expert. Generate 5 specific search keywords for this Amazon product: "{product_name}".
        Return ONLY a JSON object with a "keywords" field containing a list of strings.
        Example: {{"keywords": ["keyword1", "keyword2", "keyword3", "keyword4", "keyword5"]}}
        """

        try:
            completion = self.client.chat.completions.create(
                messages=[{"role": "user", "content": prompt}],
                model=self.model,
                temperature=0.7,
                response_format={"type": "json_object"}
            )
            content = completion.choices[0].message.content
            data = json.loads(content)

            if isinstance(data, list):
                return data
            if "keywords" in data:
                return data["keywords"]
            return list(data.values())[0]

        except Exception as e:
            print(f"LLM Error (Keywords): {e}")
            return self._mock_keywords(product_name)

    def rank_relevance(self, query_product: str, candidate: Candidate) -> float:
        """Score relevance of a candidate product (0.0 to 1.0)."""
        if self.use_mock:
            return self._mock_score(query_product, candidate)

        prompt = f"""
        I am selling: "{query_product}".
        I found a potential competitor product: "{candidate.name}"
        (Category: {candidate.category}, Price: ${candidate.price}, Rating: {candidate.rating}).

        Is this a good direct competitor to benchmark against?
        Score from 0.0 (completely irrelevant) to 1.0 (perfect competitor match).

        Return JSON with a "score" field.
        """

        try:
            completion = self.client.chat.completions.create(
                messages=[{"role": "user", "content": prompt}],
                model=self.model,
                temperature=0.1,
                response_format={"type": "json_object"}
            )
            content = completion.choices[0].message.content
            data = json.loads(content)
            return float(data.get("score", 0.0))

        except Exception as e:
            print(f"LLM Error (Rank): {e}")
            return self._mock_score(query_product, candidate)

    def _mock_keywords(self, product_name: str) -> List[str]:
        """Generate mock keywords for testing."""
        words = product_name.lower().split()
        return [
            product_name,
            f"best {words[-1]}",
            f"{words[0]} alternative",
            f"premium {words[-1]}",
            f"{words[-1]} for desk"
        ]

    def _mock_score(self, query: str, candidate: Candidate) -> float:
        """Generate mock relevance score for testing."""
        # Simple heuristic: check if category or words overlap
        query_words = set(query.lower().split())
        candidate_words = set(candidate.name.lower().split())
        overlap = len(query_words & candidate_words)

        if "stand" in query.lower() and "stand" in candidate.name.lower():
            return 0.85 + (overlap * 0.02)
        elif "case" in candidate.name.lower():
            return 0.2  # Wrong category
        elif "holder" in candidate.name.lower():
            return 0.6  # Related but not exact
        else:
            return 0.4 + (overlap * 0.1)


# The Pipeline

class CompetitorDiscoveryPipeline:
    """
    A multi-step pipeline to find the best competitor product.

    Steps:
    1. Generate Keywords (LLM)
    2. Retrieve Candidates (Mock Database)
    3. Filter by Price
    4. Filter by Rating
    5. LLM Ranking
    6. Final Selection
    """

    def __init__(self):
        self.llm = LlamaLLM()
        self.catalog = self._create_mock_catalog()

    def _create_mock_catalog(self) -> List[Candidate]:
        """Create a mock product catalog."""
        catalog = []

        # Good matches - laptop stands
        for i in range(10):
            catalog.append(Candidate(
                id=f"stand_{i}",
                name=f"Laptop Stand Aluminum Adjustable Model {i}",
                price=25 + i * 5,
                category="Electronics",
                rating=4.0 + (i % 5) * 0.1
            ))

        # Bad matches - phone cases
        for i in range(5):
            catalog.append(Candidate(
                id=f"case_{i}",
                name=f"iPhone 15 Pro Max Case {i}",
                price=15 + i * 2,
                category="Accessories",
                rating=4.2
            ))

        # Ambiguous matches - book holders
        for i in range(5):
            catalog.append(Candidate(
                id=f"holder_{i}",
                name=f"Wooden Book Holder Desktop {i}",
                price=20 + i * 3,
                category="Office",
                rating=3.8 + i * 0.1
            ))

        return catalog

    def run(self, input_product_name: str) -> Optional[Candidate]:
        """
        Run the competitor discovery pipeline.

        Args:
            input_product_name: The product to find competitors for

        Returns:
            The best competitor candidate, or None if no match found
        """
        # Start X-Ray Run
        run_id = xray.start_run(
            pipeline_name="competitor-discovery",
            metadata={
                "input_product": input_product_name,
                "catalog_size": len(self.catalog)
            },
            tags=["demo", "competitor-analysis"]
        )

        print(f"\n{'='*60}")
        print(f"Pipeline Run: {run_id[:8]}...")
        print(f"Input Product: {input_product_name}")
        print(f"{'='*60}")

        try:
            # Step 1: Keyword Generation (LLM)
            keywords = self._step_generate_keywords(input_product_name)

            # Step 2: Retrieval
            candidates = self._step_retrieve_candidates(keywords)

            # Step 3: Price Filter
            price_filtered = self._step_filter_price(candidates, max_price=60)

            # Step 4: Rating Filter
            rating_filtered = self._step_filter_rating(price_filtered, min_rating=3.5)

            # Step 5: LLM Ranking
            ranked = self._step_llm_ranking(input_product_name, rating_filtered)

            # Step 6: Final Selection
            winner = self._step_select_winner(ranked)

            # End run successfully
            xray.end_run(
                status="completed",
                result={"winner_id": winner.id if winner else None}
            )

            return winner

        except Exception as e:
            print(f"Pipeline Error: {e}")
            xray.end_run(status="failed", error=str(e))
            raise

    def _step_generate_keywords(self, product_name: str) -> List[str]:
        """Step 1: Generate search keywords using LLM."""
        with xray.step("keyword_generation", StepType.LLM, config={"model": self.llm.model}):
            keywords = self.llm.generate_keywords(product_name)

            # Record the generation as a decision
            xray.record_decision(
                candidate_id="keywords",
                state=DecisionState.SELECTED,
                reason_code="GENERATED",
                reason_msg=f"Generated {len(keywords)} keywords",
                metadata={"keywords": keywords}
            )

            print(f"\n[1] Keyword Generation")
            print(f"    Generated: {keywords}")

        return keywords

    def _step_retrieve_candidates(self, keywords: List[str]) -> List[Candidate]:
        """Step 2: Retrieve candidates from catalog."""
        with xray.step("retrieval", StepType.RETRIEVAL, config={"keywords": keywords}):
            # In reality, this would search a database
            # For demo, we return all products
            candidates = self.catalog.copy()

            for c in candidates:
                xray.record_decision(
                    candidate_id=c.id,
                    state=DecisionState.KEPT,
                    reason_code="RETRIEVED",
                    reason_msg=f"Retrieved from catalog",
                    metadata=c.to_dict()
                )

            print(f"\n[2] Retrieval")
            print(f"    Retrieved: {len(candidates)} candidates")

        return candidates

    def _step_filter_price(self, candidates: List[Candidate], max_price: float) -> List[Candidate]:
        """Step 3: Filter by price."""
        passed = []

        with xray.step("price_filter", StepType.FILTER, config={"max_price": max_price}):
            for c in candidates:
                if c.price > max_price:
                    xray.reject(
                        c.id,
                        "PRICE_TOO_HIGH",
                        f"${c.price} exceeds max ${max_price}",
                        metadata={"price": c.price, "max_price": max_price}
                    )
                else:
                    xray.keep(c.id, reason_code="PRICE_OK")
                    passed.append(c)

            print(f"\n[3] Price Filter (max ${max_price})")
            print(f"    Passed: {len(passed)}/{len(candidates)}")

        return passed

    def _step_filter_rating(self, candidates: List[Candidate], min_rating: float) -> List[Candidate]:
        """Step 4: Filter by rating."""
        passed = []

        with xray.step("rating_filter", StepType.FILTER, config={"min_rating": min_rating}):
            for c in candidates:
                if c.rating < min_rating:
                    xray.reject(
                        c.id,
                        "RATING_TOO_LOW",
                        f"Rating {c.rating} below minimum {min_rating}",
                        metadata={"rating": c.rating, "min_rating": min_rating}
                    )
                else:
                    xray.keep(c.id, reason_code="RATING_OK")
                    passed.append(c)

            print(f"\n[4] Rating Filter (min {min_rating})")
            print(f"    Passed: {len(passed)}/{len(candidates)}")

        return passed

    def _step_llm_ranking(
        self,
        query_product: str,
        candidates: List[Candidate]
    ) -> List[tuple]:
        """Step 5: Rank candidates using LLM."""
        scored = []

        with xray.step("llm_ranking", StepType.RANK, config={"threshold": 0.5}):
            for c in candidates:
                score = self.llm.rank_relevance(query_product, c)

                if score >= 0.5:
                    xray.record_decision(
                        candidate_id=c.id,
                        state=DecisionState.KEPT,
                        reason_code="HIGH_RELEVANCE",
                        reason_msg=f"Score {score:.2f} >= 0.5",
                        score=score
                    )
                    scored.append((c, score))
                else:
                    xray.record_decision(
                        candidate_id=c.id,
                        state=DecisionState.REJECTED,
                        reason_code="LOW_RELEVANCE",
                        reason_msg=f"Score {score:.2f} < 0.5",
                        score=score
                    )

            # Sort by score descending
            scored.sort(key=lambda x: x[1], reverse=True)

            print(f"\n[5] LLM Ranking (threshold 0.5)")
            print(f"    Passed: {len(scored)}/{len(candidates)}")
            if scored:
                print(f"    Top 3: {[(c.name[:30], f'{s:.2f}') for c, s in scored[:3]]}")

        return scored

    def _step_select_winner(self, ranked: List[tuple]) -> Optional[Candidate]:
        """Step 6: Select the final winner."""
        winner = None

        with xray.step("final_selection", StepType.SELECT):
            if ranked:
                winner, score = ranked[0]
                xray.select(
                    winner.id,
                    reason_code="TOP_RANKED",
                    reason_msg=f"Highest score: {score:.2f}",
                    score=score
                )
                print(f"\n[6] Final Selection")
                print(f"    Winner: {winner.name}")
                print(f"    Score: {score:.2f}")
            else:
                xray.record_decision(
                    candidate_id="none",
                    state=DecisionState.ERROR,
                    reason_code="NO_CANDIDATES",
                    reason_msg="No candidates passed all filters"
                )
                print(f"\n[6] Final Selection")
                print(f"    Winner: None (no candidates)")

        return winner


# Main

def run_demo():
    """Run the demo pipeline with multiple products."""
    pipeline = CompetitorDiscoveryPipeline()

    test_products = [
        "MacBook Pro Stand",
        "Laptop Cooling Pad",
        "Desk Organizer",
    ]

    results = []
    for product in test_products:
        winner = pipeline.run(product)
        results.append({
            "input": product,
            "winner": winner.name if winner else "None"
        })

    print("\n" + "="*60)
    print("SUMMARY")
    print("="*60)
    for r in results:
        print(f"  {r['input']} -> {r['winner']}")


if __name__ == "__main__":
    run_demo()
