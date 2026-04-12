"""ConsolidateAgent — LangChain SQL Agent for cross-memory consolidation."""

import json
import logging
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from langchain_community.utilities import SQLDatabase
from langchain_community.agent_toolkits import create_sql_agent
from langchain_openai import ChatOpenAI
from langchain_anthropic import ChatAnthropic

from .nemotron_client import NemotronClient
from .memory_manager import MemoryManager
from .agent_log import AgentLog

log = logging.getLogger("manatuabon")

class ConsolidateAgent:
    """Connect memories over time and generate insights using LangChain SQL Agent."""

    def __init__(self, nemotron: NemotronClient, memory: MemoryManager, agent_log: AgentLog):
        self.nemotron = nemotron
        self.memory = memory
        self.agent_log = agent_log
        self.council = None  # Injected after init (Phase 18)
        
        log.info("Initializing LangChain SQL Agent runtime...")
        self.db = SQLDatabase.from_uri(f"sqlite:///{Path(self.memory.db_path).resolve()}")
        self.llm_local = ChatOpenAI(
            base_url=f"{self.nemotron.base_url}/v1", 
            api_key="lm-studio", 
            temperature=0.4
        )

    def _get_sql_agent(self, llm_engine):
        return create_sql_agent(
            llm=llm_engine,
            db=self.db,
            agent_type="zero-shot-react-description",
            verbose=True,
            handle_parsing_errors=True
        )

    def _select_source_memories(self, evidence_text: str, limit: int = 5) -> tuple[list[dict], list[str], list[dict]]:
        recent_memories = self.memory.get_memories()[:10]
        if not recent_memories:
            return [], [], []

        evidence_terms = IngestAgent._tokenize_context_terms(evidence_text)
        evidence_domains = IngestAgent._detect_domains(evidence_text)
        ranked = []
        for index, memory in enumerate(recent_memories):
            mem_terms = IngestAgent._tokenize_context_terms(
                memory.get("summary", ""),
                memory.get("entities", []),
                memory.get("domain_tags", []),
            )
            overlap = len(evidence_terms & mem_terms)
            domain_overlap = len(evidence_domains & set(memory.get("domain_tags") or []))
            score = overlap + (2 * domain_overlap) + (0.5 if memory.get("confidence", 0.0) >= 0.6 else 0.0)
            ranked.append((score, overlap, domain_overlap, -index, memory))

        ranked.sort(reverse=True)
        selected = [item[4] for item in ranked if item[0] > 0][:limit]
        if not selected:
            selected = recent_memories[: min(3, len(recent_memories))]

        memory_domains = sorted({
            domain
            for memory in selected
            for domain in (memory.get("domain_tags") or [])
        })

        helper = IngestAgent(self.nemotron, self.memory, self.agent_log)
        founding_hypotheses = self.memory.get_founding_hypotheses()
        _, selected_hypotheses, context_domains = helper._build_hypothesis_context_payload(
            founding_hypotheses,
            evidence_text=evidence_text,
            entities=[entity for memory in selected for entity in (memory.get("entities") or [])],
            limit=5,
        )

        return selected, sorted(set(context_domains) | set(memory_domains)), selected_hypotheses

    def run(self) -> dict | None:
        log.info("Starting SQL Console Consolidation cycle...")
        self.agent_log.add("consolidation_start", "Executing LangChain SQL queries against DB")
        
        # Step 1: Autonomous SQL RAG Query
        sql_prompt = """
        You are MANATUABON, an autonomous astrophysics intelligence.
        Your SQLite database contains structural tables: 'memories', 'hypotheses', and 'simulations'.
        Query the database to find connections between the most recent 10 memories and active hypotheses.
        Synthesize a detailed textual report highlighting any anomalies, connections, and evidence.
        """
        
        sql_insight_text = ""
        used_cloud = False
        try:
            log.info("Dispatching Local SQL Agent (Nemotron 30B)...")
            local_agent = self._get_sql_agent(self.llm_local)
            agent_response = local_agent.invoke({"input": sql_prompt})
            sql_insight_text = agent_response.get("output", "")
            log.info(f"Local SQL Agent Output: {sql_insight_text[:100]}...")
            
            # Confidence-based escalation: if local response is too short or vague
            if len(sql_insight_text.strip()) < 50:
                log.warning("[CONFIDENCE ESCALATION] Local response too shallow (%d chars) — escalating to Cloud...", len(sql_insight_text))
                self.agent_log.add("confidence_escalation", f"Local response only {len(sql_insight_text)} chars — escalating")
                raise Exception("Low-confidence local response — triggering cloud fallback")
            
        except Exception as e:
            log.warning(f"Local SQL Agent threw exception: {e}")
            log.warning("[ESCALATING TO CLOUD] Handing off logic to Claude Sonnet 4.6...")
            self.agent_log.add("cloud_escalation", "Nemotron failed or low-confidence; hot-swapping to ChatAnthropic")
            
            # Hot-swap to Cloud Brain
            try:
                anthropic_key = os.environ.get("ANTHROPIC_API_KEY")
                if not anthropic_key:
                    raise ValueError("ANTHROPIC_API_KEY is missing from .env!")
                    
                llm_cloud = ChatAnthropic(
                    model="claude-4.6-sonnet", 
                    api_key=anthropic_key, 
                    temperature=0.4
                )
                cloud_agent = self._get_sql_agent(llm_cloud)
                agent_response = cloud_agent.invoke({"input": sql_prompt})
                sql_insight_text = agent_response.get("output", "")
                used_cloud = True
                log.info(f"Cloud SQL Agent Output: {sql_insight_text[:100]}...")
                
            except Exception as cloud_e:
                log.error(f"Cloud SQL Agent also failed: {cloud_e}")
                self.agent_log.add("consolidation_failed", "Both Local and Cloud SQL Agents failed")
                return None
            
        # Step 2: Format SQL Findings into strict JSON Schema
        user_prompt = f"SQL Database RAG Findings:\n{sql_insight_text}\n\nAnalyze these findings and map them into the requested JSON schema."
        
        result = self.nemotron.chat_json(CONSOLIDATE_SYSTEM_PROMPT, user_prompt, temperature=0.6)
        if not result:
            log.warning("Nemotron JSON formatter failed to parse SQL findings.")
            self.agent_log.add("consolidation_failed", "Invalid JSON formatter payload")
            return None
            
        insight_id = f"insight_{int(time.time())}"
        insight_obj = {
            "id": insight_id,
            "timestamp": datetime.now().isoformat(),
            "new_insight": result.get("new_insight", sql_insight_text[:500]),
            "connections": result.get("connections", []),
            "next_simulation_recommended": result.get("next_simulation")
        }
        
        # Save insights and queue simulations — route through Council
        new_hyp = result.get("new_hypothesis")
        if new_hyp and isinstance(new_hyp, dict) and new_hyp.get("title"):
             source_memories, evidence_domains, selected_hypotheses = self._select_source_memories(
                 " ".join([
                     new_hyp.get("title", ""),
                     new_hyp.get("body", ""),
                     sql_insight_text,
                     result.get("new_insight", ""),
                 ]),
                 limit=5,
             )
             helper = IngestAgent(self.nemotron, self.memory, self.agent_log)
             hyp_obj = helper._build_generated_hypothesis_payload(
                 new_hyp,
                 hypothesis_id=f"AUTO-{int(time.time())}",
                 source_memories=source_memories,
                 selected_hypotheses=selected_hypotheses,
                 evidence_domains=evidence_domains,
                 confidence_reason="Generated from SQL consolidation over recent memory evidence.",
                 source_label="SQL Agent Inference",
             )
             if self.council:
                 council_result = self.council.review(hyp_obj)
                 self.agent_log.add("hypothesis_reviewed", f"Council (RAG): {council_result.get('decision')} — {hyp_obj['title']}", {"hypothesis_id": hyp_obj["id"]})
             else:
                 self.memory.add_auto_hypothesis(hyp_obj)
                 self.agent_log.add("hypothesis_generated", f"New hypothesis (RAG): {hyp_obj['title']}", {"hypothesis_id": hyp_obj["id"]})
             
        if insight_obj.get("next_simulation_recommended"):
            sim_task = {
                "id": f"sim_{int(time.time())}",
                "timestamp": datetime.now().isoformat(),
                "recommendation": insight_obj["next_simulation_recommended"],
                "status": "pending",
                "source_insight": insight_id
            }
            self.memory.add_simulation_task(sim_task)
            self.agent_log.add("simulation_queued", f"Queued: {sim_task['recommendation'][:60]}", {"sim_id": sim_task["id"]})

        mast_targets = result.get("mast_targets_to_query", [])
        if mast_targets and isinstance(mast_targets, list):
            valid_targets = [str(t) for t in mast_targets if len(str(t)) > 2]
            if valid_targets:
                self.memory.queue_mast_targets(valid_targets)
                self.agent_log.add("telescope_targeted", f"Autonomous API Target queued: {', '.join(valid_targets)}")

        radio_targets = result.get("radio_targets_to_query", [])
        if radio_targets and isinstance(radio_targets, list):
            valid_radio = [t for t in radio_targets if isinstance(t, dict) and t.get("target") and t.get("type")]
            if valid_radio:
                self.memory.queue_radio_targets(valid_radio)
                self.agent_log.add("radio_targeted", f"Autonomous Radio Target queued: {len(valid_radio)} objects")

        self.agent_log.add("consolidation_complete", f"Insight: {insight_obj.get('new_insight', sql_insight_text[:60])}...", {"insight_id": insight_id, "used_cloud": used_cloud})
        
        # Hypothesis evolution: auto-promote/flag based on evidence
        try:
            self.memory.auto_promote_hypotheses()
        except Exception as e:
            log.warning(f"Hypothesis evolution check failed: {e}")

        # Evidence Hunter: actively search for evidence to satisfy pending requests
        try:
            from evidence_hunter import EvidenceHunter
            hunter = EvidenceHunter(self.memory, self.agent_log)
            hunt_result = hunter.hunt()
            if hunt_result.get("requests_satisfied"):
                log.info("Evidence Hunter satisfied %d request(s)", hunt_result["requests_satisfied"])
        except Exception as e:
            log.warning(f"Evidence Hunter failed: {e}")

        # Review Council: re-evaluate any 'held' hypotheses from prior cycles
        if self.council:
            try:
                self.council.re_evaluate_held()
            except Exception as e:
                log.warning(f"Council re-evaluation failed: {e}")
        
        log.info("Consolidation cycle complete.")
        return insight_obj



