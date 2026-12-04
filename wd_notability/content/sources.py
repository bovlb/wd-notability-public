from collections.abc import AsyncGenerator, Generator

from wd_notability.content.policy import load_content_policy_config
from wd_notability.models import Detector, Entity, NotabilityCriterion, NotabilityLevel, SignalResult
from wd_notability.property_index import property_index


class SourcesDetector(Detector):
    # Cached property set populated from Wikidata on first use.
    PROPERTIES_THAT_SUGGEST_STRONG_NOTABILITY: set[str] | None = None
    PROPERTIES_THAT_SUGGEST_STRONG_NOTABILITY_QID: str | None = None

    def __init__(self) -> None:
        super().__init__("sources", NotabilityCriterion.N2b)

    @staticmethod
    async def _policy_config():
        return (await load_content_policy_config()).config.sources

    def _all_references(self, entity: Entity) -> Generator[dict, None, None]:
        for prop_claims in entity.get("claims", {}).values():
            for claim in prop_claims:
                for ref in claim.get("references", []):
                    yield ref["snaks"]

    def _has_property(self, entity: Entity, prop: str) -> bool:
        return prop in entity.get("claims", {})

    def _snak_value(self, snak: dict):
        datavalue = snak.get("datavalue", {})
        if isinstance(datavalue, dict):
            return datavalue.get("value")
        return None

    def _reference_values(self, reference: dict, prop: str) -> list[object]:
        snaks = reference.get(prop, [])
        if not isinstance(snaks, list):
            return []
        return [self._snak_value(snak) for snak in snaks if isinstance(snak, dict)]

    def _claim_values(self, entity: Entity, prop: str) -> list[object]:
        claims = entity.get("claims", {}).get(prop, [])
        if not isinstance(claims, list):
            return []
        values: list[object] = []
        for claim in claims:
            if isinstance(claim, dict):
                mainsnak = claim.get("mainsnak", {})
                if isinstance(mainsnak, dict):
                    values.append(self._snak_value(mainsnak))
        return values

    async def _ensure_property_set(self, policy) -> None:
        if (
            self.PROPERTIES_THAT_SUGGEST_STRONG_NOTABILITY is None
            or self.PROPERTIES_THAT_SUGGEST_STRONG_NOTABILITY_QID != policy.strong_identifier_property_qid
        ):
            property_sets = await property_index.property_instances_for(
                [policy.strong_identifier_property_qid]
            )
            self.__class__.PROPERTIES_THAT_SUGGEST_STRONG_NOTABILITY = property_sets.get(
                policy.strong_identifier_property_qid,
                set(),
            )
            self.__class__.PROPERTIES_THAT_SUGGEST_STRONG_NOTABILITY_QID = policy.strong_identifier_property_qid

    async def detect(self, entity: Entity) -> AsyncGenerator[SignalResult, None]:
        policy = await self._policy_config()
        await self._ensure_property_set(policy)
        strong_props = self.PROPERTIES_THAT_SUGGEST_STRONG_NOTABILITY or set()

        for reference in self._all_references(entity):
            for prop in policy.strong_reference_properties:
                if prop in reference:
                    yield self.make_signal(level=NotabilityLevel.STRONG, key="sources_strong_reference_property", properties={"property": prop, "values": self._reference_values(reference, prop)})
                    break
            else:
                for prop in policy.weak_reference_properties:
                    if prop in reference:
                        yield self.make_signal(level=NotabilityLevel.WEAK, key="sources_weak_reference_property", properties={"property": prop, "values": self._reference_values(reference, prop)})
                        break

        for prop in strong_props:
            if self._has_property(entity, prop):
                yield self.make_signal(level=NotabilityLevel.STRONG, key="sources_strong_identifier", properties={"property": prop, "values": self._claim_values(entity, prop)})

        for prop in policy.other_strong_properties:
            if self._has_property(entity, prop):
                yield self.make_signal(level=NotabilityLevel.STRONG, key="sources_other_strong_property", properties={"property": prop, "values": self._claim_values(entity, prop)})

        for prop in policy.weak_properties:
            if self._has_property(entity, prop):
                yield self.make_signal(level=NotabilityLevel.WEAK, key="sources_other_weak_property", properties={"property": prop, "values": self._claim_values(entity, prop)})


# Shared sources detector registered with the content source.
SOURCES_DETECTOR = SourcesDetector()
