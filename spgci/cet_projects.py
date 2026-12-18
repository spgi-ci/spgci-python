from __future__ import annotations
from datetime import date
from typing import Literal, Optional, Union
import pandas as pd
from pandas import DataFrame, Series
from requests import Response
from spgci.api_client import get_data
from spgci.utilities import list_to_filter

ProjectsDataset = Literal[
    "onshore-wind",
    "offshore-wind",
    "energy-storage",
    "pv",
    "geothermal",
    "smr",
    "csp",
    "ccus",
    "tenders",
    "offtake-contracts",
    "hydrogen",
    "bioenergy",
    "all-clean-power",
    "companies",
    "blue-hydrogen",
]


class CetProjects:
    """Client for CET project datasets (onshore and offshore wind, solar PV, CSP, geothermal, SMR, energy storage, hydrogen, CCUS, bioenergy and other clean power projects, plus tenders, offtake contracts and project companies)."""

    _dataset_to_path = {
        "onshore-wind": "analytics/cet/projects/v1/onshore-wind",
        "offshore-wind": "analytics/cet/projects/v1/offshore-wind",
        "energy-storage": "analytics/cet/projects/v1/energy-storage",
        "pv": "analytics/cet/projects/v1/pv",
        "geothermal": "analytics/cet/projects/v1/geothermal",
        "smr": "analytics/cet/projects/v1/smr",
        "csp": "analytics/cet/projects/v1/csp",
        "ccus": "analytics/cet/projects/v1/ccus",
        "tenders": "analytics/cet/projects/v1/tenders",
        "offtake-contracts": "analytics/cet/projects/v1/offtake-contracts",
        "hydrogen": "analytics/cet/projects/v1/hydrogen",
        "bioenergy": "analytics/cet/projects/v1/bioenergy",
        "all-clean-power": "analytics/cet/projects/v1/all-clean-power",
        "companies": "analytics/cet/projects/v1/companies",
        "blue-hydrogen": "analytics/cet/projects/v1/blue-hydrogen",
    }

    def get_unique_values(
        self,
        dataset: ProjectsDataset,
        columns: Union[list[str], str],
        filter_exp: Optional[str] = None,
    ) -> DataFrame:
        """Return unique values or combinations for API camelCase columns."""
        group_by = ", ".join(columns) if isinstance(columns, list) else columns
        if not group_by.strip():
            raise ValueError("columns must contain at least one column name")
        params = {"GroupBy": group_by, "pageSize": 5000}
        if filter_exp is not None:
            params["filter"] = filter_exp
        return get_data(
            path=self._dataset_to_path[dataset],
            params=params,
            df_fn=self._convert_unique_values_to_df,
            paginate=True,
        )

    def get_onshore_wind(
        self,
        *,
        project_name: Optional[Union[list[str], Series[str], str]] = None,
        project_name_native: Optional[Union[list[str], Series[str], str]] = None,
        project_phase: Optional[Union[list[str], Series[str], str]] = None,
        project_name_full: Optional[Union[list[str], Series[str], str]] = None,
        record_id: Optional[Union[list[str], Series[str], str]] = None,
        technology: Optional[Union[list[str], Series[str], str]] = None,
        technology_major: Optional[Union[list[str], Series[str], str]] = None,
        technologies_present: Optional[Union[list[str], Series[str], str]] = None,
        is_hybrid_project: Optional[Union[list[str], Series[str], str]] = None,
        tender_name: Optional[Union[list[str], Series[str], str]] = None,
        is_tendered_project: Optional[Union[list[str], Series[str], str]] = None,
        geography: Optional[Union[list[str], Series[str], str]] = None,
        iso_rto_region: Optional[Union[list[str], Series[str], str]] = None,
        region_minor: Optional[Union[list[str], Series[str], str]] = None,
        region_major: Optional[Union[list[str], Series[str], str]] = None,
        state_province: Optional[Union[list[str], Series[str], str]] = None,
        city_county: Optional[Union[list[str], Series[str], str]] = None,
        latitude: Optional[Union[list[str], Series[str], str]] = None,
        longitude: Optional[Union[list[str], Series[str], str]] = None,
        project_status: Optional[Union[list[str], Series[str], str]] = None,
        project_status_major: Optional[Union[list[str], Series[str], str]] = None,
        project_capacity_uom: Optional[Union[list[str], Series[str], str]] = None,
        project_capacity_ac: Optional[Union[list[str], Series[str], str]] = None,
        date_announced: Optional[date] = None,
        date_announced_lt: Optional[date] = None,
        date_announced_lte: Optional[date] = None,
        date_announced_gt: Optional[date] = None,
        date_announced_gte: Optional[date] = None,
        year_announced: Optional[Union[list[str], Series[str], str]] = None,
        date_permitting_completion: Optional[date] = None,
        date_permitting_completion_lt: Optional[date] = None,
        date_permitting_completion_lte: Optional[date] = None,
        date_permitting_completion_gt: Optional[date] = None,
        date_permitting_completion_gte: Optional[date] = None,
        date_financed: Optional[date] = None,
        date_financed_lt: Optional[date] = None,
        date_financed_lte: Optional[date] = None,
        date_financed_gt: Optional[date] = None,
        date_financed_gte: Optional[date] = None,
        date_construction: Optional[date] = None,
        date_construction_lt: Optional[date] = None,
        date_construction_lte: Optional[date] = None,
        date_construction_gt: Optional[date] = None,
        date_construction_gte: Optional[date] = None,
        date_completed: Optional[date] = None,
        date_completed_lt: Optional[date] = None,
        date_completed_lte: Optional[date] = None,
        date_completed_gt: Optional[date] = None,
        date_completed_gte: Optional[date] = None,
        date_online: Optional[date] = None,
        date_online_lt: Optional[date] = None,
        date_online_lte: Optional[date] = None,
        date_online_gt: Optional[date] = None,
        date_online_gte: Optional[date] = None,
        year_online: Optional[Union[list[str], Series[str], str]] = None,
        date_offline: Optional[date] = None,
        date_offline_lt: Optional[date] = None,
        date_offline_lte: Optional[date] = None,
        date_offline_gt: Optional[date] = None,
        date_offline_gte: Optional[date] = None,
        year_offline: Optional[Union[list[str], Series[str], str]] = None,
        investment_currency: Optional[Union[list[str], Series[str], str]] = None,
        investment_value: Optional[Union[list[str], Series[str], str]] = None,
        investment_usd_value: Optional[Union[list[str], Series[str], str]] = None,
        capex_support_scheme_name: Optional[Union[list[str], Series[str], str]] = None,
        has_capex_support: Optional[Union[list[str], Series[str], str]] = None,
        financing_currency: Optional[Union[list[str], Series[str], str]] = None,
        financing_value: Optional[Union[list[str], Series[str], str]] = None,
        financing_usd_value: Optional[Union[list[str], Series[str], str]] = None,
        financing_provider: Optional[Union[list[str], Series[str], str]] = None,
        funding_currency: Optional[Union[list[str], Series[str], str]] = None,
        funding_value: Optional[Union[list[str], Series[str], str]] = None,
        funding_usd_value: Optional[Union[list[str], Series[str], str]] = None,
        funding_provider: Optional[Union[list[str], Series[str], str]] = None,
        project_spv_company_name: Optional[Union[list[str], Series[str], str]] = None,
        developer: Optional[Union[list[str], Series[str], str]] = None,
        operator: Optional[Union[list[str], Series[str], str]] = None,
        epc_contractor: Optional[Union[list[str], Series[str], str]] = None,
        oand_m_contractor: Optional[Union[list[str], Series[str], str]] = None,
        oand_m_contract_start_date: Optional[date] = None,
        oand_m_contract_start_date_lt: Optional[date] = None,
        oand_m_contract_start_date_lte: Optional[date] = None,
        oand_m_contract_start_date_gt: Optional[date] = None,
        oand_m_contract_start_date_gte: Optional[date] = None,
        oand_m_duration_year: Optional[Union[list[str], Series[str], str]] = None,
        oand_m_contract_end_date: Optional[date] = None,
        oand_m_contract_end_date_lt: Optional[date] = None,
        oand_m_contract_end_date_lte: Optional[date] = None,
        oand_m_contract_end_date_gt: Optional[date] = None,
        oand_m_contract_end_date_gte: Optional[date] = None,
        primary_owner: Optional[Union[list[str], Series[str], str]] = None,
        primary_owner_share: Optional[Union[list[str], Series[str], str]] = None,
        other_owner: Optional[Union[list[str], Series[str], str]] = None,
        legacy_owner: Optional[Union[list[str], Series[str], str]] = None,
        offtake_name: Optional[Union[list[str], Series[str], str]] = None,
        wind_turbine_supplier: Optional[Union[list[str], Series[str], str]] = None,
        wind_turbine_configuration: Optional[Union[list[str], Series[str], str]] = None,
        wind_turbine_platform: Optional[Union[list[str], Series[str], str]] = None,
        wind_turbine_quantity_units: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_turbine_nominal_rating_megawatt: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_turbine_rotor_diameter_meter: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_turbine_hub_height_meter: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_turbine_specific_power_watts_per_square_meter: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_turbine_nominal_rating_segment: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_turbine_rotor_diameter_segment: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_turbine_specific_power_segment: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        created_time: Optional[date] = None,
        created_time_lt: Optional[date] = None,
        created_time_lte: Optional[date] = None,
        created_time_gt: Optional[date] = None,
        created_time_gte: Optional[date] = None,
        modified_time: Optional[date] = None,
        modified_time_lt: Optional[date] = None,
        modified_time_lte: Optional[date] = None,
        modified_time_gt: Optional[date] = None,
        modified_time_gte: Optional[date] = None,
        filter_exp: Optional[str] = None,
        page: int = 1,
        page_size: int = 5000,
        raw: bool = False,
        paginate: bool = False,
    ) -> Union[DataFrame, Response]:
        """Get data from the onshore-wind dataset (Onshore Wind Projects).

        Table of key data points relating to onshore wind power plants, including information on location, capacity, stakeholders, technology, status and more.

        Parameters
        ----------
        project_name: Optional[Union[list[str], Series[str], str]]
            Official or publicly known name of the project. Used for project-level tracking and correlation with asset databases.
        project_name_native: Optional[Union[list[str], Series[str], str]]
            Native or local-language version of the project name, if applicable. Supports regional context and enhances recognition in non-English-speaking markets.
        project_phase: Optional[Union[list[str], Series[str], str]]
            Indicates the specific stage or phase of the project’s development, such as Phase 1, Phase 2, Pilot, or Expansion. For instance it helps differentiate between multiple phases within a single wind farm or cluster.
        project_name_full: Optional[Union[list[str], Series[str], str]]
            Extended full name of the project created by amalgamating the project name with the project phase.
        record_id: Optional[Union[list[str], Series[str], str]]
            A unique alphanumeric identifier assigned to each record using internal naming conventions. The format ensures consistency, deduplication, and cross-system integration. Each ID includes a team/source prefix (e.g., CET), a technology tag (e.g., ESS, WIND, PV), a concept label indicating asset type (e.g., PROJ for project, FAC for factory), and a sequential numeric code (e.g., CETPROJSMR8, CETESSFAC1194)
        technology: Optional[Union[list[str], Series[str], str]]
            The primary energy generation, storage, transmission, or conversion technology associated with the asset or facility.
        technology_major: Optional[Union[list[str], Series[str], str]]
            The top-level category representing the hierarchical parent of the specific technology. It provides a generalized classification of the asset's function within the energy system (e.g., power generation, energy storage, hydrogen production)
        technologies_present: Optional[Union[list[str], Series[str], str]]
            Field listing all technologies deployed within the hybrid project (e.g., Wind, Solar, Energy Storage, Hydrogen). Enables multi-technology tracking and categorization.
        is_hybrid_project: Optional[Union[list[str], Series[str], str]]
            Binary flag (Yes/No) indicating whether the project integrates multiple technologies (e.g., wind-solar hybrid, wind-storage hybrid). Used to identify hybridization in project architecture.
        tender_name: Optional[Union[list[str], Series[str], str]]
            Name of the tender associated with the project.
        is_tendered_project: Optional[Union[list[str], Series[str], str]]
            Indicator of whether the project has gone through a formal tendering process.
        geography: Optional[Union[list[str], Series[str], str]]
            Official S&P Global Ontology classification for geography and regions
        iso_rto_region: Optional[Union[list[str], Series[str], str]]
            Indicates the Independent System Operator (ISO) or Regional Transmission Organization (RTO) jurisdiction the project falls under. Primarily used for U.S.-based projects to classify grid connectivity zones such as PJM, ERCOT, MISO, CAISO, etc. Enables transmission-level segmentation and regulatory analysis.
        region_minor: Optional[Union[list[str], Series[str], str]]
            Subregional grouping derived from Geography to enable structured aggregation and analysis. Examples: Southeast Asia, Central Europe, East Africa.
        region_major: Optional[Union[list[str], Series[str], str]]
            High-level macro-region associated with the Geography, used for global rollups and strategic segmentation. Examples: Asia Pacific, Europe, Middle East & Africa, Americas.
        state_province: Optional[Union[list[str], Series[str], str]]
            Name of the state, province, or equivalent first-level administrative division associated with the geography.
        city_county: Optional[Union[list[str], Series[str], str]]
            Name of the city, municipality, or county where the entity (e.g., factory, plant, project site) is located.
        latitude: Optional[Union[list[str], Series[str], str]]
            Latitude coordinate of the asset location, stored in decimal format.
        longitude: Optional[Union[list[str], Series[str], str]]
            Longitude coordinate of the factory location, stored in decimal format.
        project_status: Optional[Union[list[str], Series[str], str]]
            Granular lifecycle status of the project based on public disclosures or internal tracking. Values reflect specific development stages such as “Announced,” “Permitted,” “Under Construction,” “Operational,” or “Decommissioned.” Serves as the base for categorization into broader lifecycle groups.
        project_status_major: Optional[Union[list[str], Series[str], str]]
            Standardized parent category that groups granular project statuses into broader lifecycle stages such as “Planned,” “Construction,” “Operating,” or “Retired.” Used for simplified filtering and high-level comparison across technologies and geographies.
        project_capacity_uom: Optional[Union[list[str], Series[str], str]]
            Reference to the official S&P Global Ontology unit of measure (e.g., megawatts, metric tons).
        project_capacity_ac: Optional[Union[list[str], Series[str], str]]
            Total installed or planned project capacity measured in megawatts (MW), using the alternating current (AC) rating. This field reflects the grid-facing capacity and is used including in interconnection planning, and capacity market analysis.
        date_announced: Optional[date]
            Full date when the entity (e.g., factory, asset, equipment supply contract, or project) was publicly announced or disclosed by a stakeholder. (DD/MM/YYYY)
        date_announced_lt: Optional[date]
            Filter records where date announced is less than the supplied date.
        date_announced_lte: Optional[date]
            Filter records where date announced is less than or equal to the supplied date.
        date_announced_gt: Optional[date]
            Filter records where date announced is greater than the supplied date.
        date_announced_gte: Optional[date]
            Filter records where date announced is greater than or equal to the supplied date.
        year_announced: Optional[Union[list[str], Series[str], str]]
            Calendar year in which the entity (e.g., factory, asset, equipment supply contract, or project) was publicly announced. (YYYY)
        date_permitting_completion: Optional[date]
            Full date when the project completed all required permitting or regulatory approvals. Indicates regulatory readiness to proceed to financing or construction. (MM/DD/YYYY)
        date_permitting_completion_lt: Optional[date]
            Filter records where date permitting completion is less than the supplied date.
        date_permitting_completion_lte: Optional[date]
            Filter records where date permitting completion is less than or equal to the supplied date.
        date_permitting_completion_gt: Optional[date]
            Filter records where date permitting completion is greater than the supplied date.
        date_permitting_completion_gte: Optional[date]
            Filter records where date permitting completion is greater than or equal to the supplied date.
        date_financed: Optional[date]
            Full date when the project achieved financial close or secured binding financing commitments. Used to mark the start of execution phase. (MM/DD/YYYY)
        date_financed_lt: Optional[date]
            Filter records where date financed is less than the supplied date.
        date_financed_lte: Optional[date]
            Filter records where date financed is less than or equal to the supplied date.
        date_financed_gt: Optional[date]
            Filter records where date financed is greater than the supplied date.
        date_financed_gte: Optional[date]
            Filter records where date financed is greater than or equal to the supplied date.
        date_construction: Optional[date]
            Full date when construction or physical build-out of the entity (e.g., factory, asset, project) commenced. Typically marks the start of civil works or infrastructure installation. (DD/MM/YYYY)
        date_construction_lt: Optional[date]
            Filter records where date construction is less than the supplied date.
        date_construction_lte: Optional[date]
            Filter records where date construction is less than or equal to the supplied date.
        date_construction_gt: Optional[date]
            Filter records where date construction is greater than the supplied date.
        date_construction_gte: Optional[date]
            Filter records where date construction is greater than or equal to the supplied date.
        date_completed: Optional[date]
            Full date when major construction activities for the project were completed. May precede grid interconnection or commissioning. (MM/DD/YYYY)
        date_completed_lt: Optional[date]
            Filter records where date completed is less than the supplied date.
        date_completed_lte: Optional[date]
            Filter records where date completed is less than or equal to the supplied date.
        date_completed_gt: Optional[date]
            Filter records where date completed is greater than the supplied date.
        date_completed_gte: Optional[date]
            Filter records where date completed is greater than or equal to the supplied date.
        date_online: Optional[date]
            Full date when the project was commissioned and began generating power or delivering product or equipment. Used to confirm the start date for commercial operations.
        date_online_lt: Optional[date]
            Filter records where date online is less than the supplied date.
        date_online_lte: Optional[date]
            Filter records where date online is less than or equal to the supplied date.
        date_online_gt: Optional[date]
            Filter records where date online is greater than the supplied date.
        date_online_gte: Optional[date]
            Filter records where date online is greater than or equal to the supplied date.
        year_online: Optional[Union[list[str], Series[str], str]]
            Calendar year in which the entity (e.g., factory, asset, project) became operational or entered into service. (YYYY)
        date_offline: Optional[date]
            Full date when the entity (e.g., factory, asset, project) ceased operations, was decommissioned, or formally retired. (DD/MM/YYYY)
        date_offline_lt: Optional[date]
            Filter records where date offline is less than the supplied date.
        date_offline_lte: Optional[date]
            Filter records where date offline is less than or equal to the supplied date.
        date_offline_gt: Optional[date]
            Filter records where date offline is greater than the supplied date.
        date_offline_gte: Optional[date]
            Filter records where date offline is greater than or equal to the supplied date.
        year_offline: Optional[Union[list[str], Series[str], str]]
            Calendar year in which the entity (e.g., factory, asset, project) ceased operations, was decommissioned, or formally retired. (YYYY)
        investment_currency: Optional[Union[list[str], Series[str], str]]
            Reference to the official currency associated with the total investment value.
        investment_value: Optional[Union[list[str], Series[str], str]]
            Total investment value associated with the entity, expressed in the designated investment currency. Represents capital expenditure for establishment, procurement, or expansion activities.
        investment_usd_value: Optional[Union[list[str], Series[str], str]]
            Total investment value associated with the entity, expressed in the designated investment currency. Represents capital expenditure for establishment, procurement, or expansion activities.
        capex_support_scheme_name: Optional[Union[list[str], Series[str], str]]
            Name of the capital expenditure (CapEx) support scheme under which the project is funded or incentivized.
        has_capex_support: Optional[Union[list[str], Series[str], str]]
            Binary flag (Yes/No) indicating whether the project receives any capital expenditure (CAPEX) support
        financing_currency: Optional[Union[list[str], Series[str], str]]
            Reference to the official currency associated with the total investment value.
        financing_value: Optional[Union[list[str], Series[str], str]]
            Total financing value associated with the entity, expressed in the designated financing currency. Represents debt-based or repayable capital secured for construction, development, or procurement activities.
        financing_usd_value: Optional[Union[list[str], Series[str], str]]
            Total financing value associated with the entity, expressed in the designated financing currency. Represents debt-based or repayable capital secured for construction, development, or procurement activities.
        financing_provider: Optional[Union[list[str], Series[str], str]]
            Name of the company or financial institution providing financing for the entity (e.g., factory, port, or project). Represents a source of repayable capital such as loans, credit facilities, or structured finance instruments.
        funding_currency: Optional[Union[list[str], Series[str], str]]
            Reference to the official currency associated with the total funding value.
        funding_value: Optional[Union[list[str], Series[str], str]]
            Total funding value associated with the entity, expressed in the designated funding currency. Represents non-repayable capital received through grants, subsidies, or public programs that do not require financial return.
        funding_usd_value: Optional[Union[list[str], Series[str], str]]
            Total funding value associated with the entity, expressed in the designated funding currency. Represents non-repayable capital received through grants, subsidies, or public programs that do not require financial return.
        funding_provider: Optional[Union[list[str], Series[str], str]]
            Name of the organization or agency providing funding for the entity (e.g., factory, port, or project). Represents a source of non-repayable capital such as grants, subsidies, or public incentive programs.
        project_spv_company_name: Optional[Union[list[str], Series[str], str]]
            Name of the Special Purpose Vehicle (SPV) company established specifically for the development, ownership, or operation of the project. SPVs are commonly used for isolating project risks and facilitating financing structures.
        developer: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies responsible for developing the entity (e.g., project, factory, or asset). This field captures the entity that led or coordinated the development process.
        operator: Optional[Union[list[str], Series[str], str]]
            Name of the company responsible for operating the entity (e.g., factory, project, port). This entity oversees day-to-day management, execution, and operational activities.
        epc_contractor: Optional[Union[list[str], Series[str], str]]
            Name of the Engineering, Procurement, and Construction (EPC) contractor responsible for executing the project. This entity oversees turnkey delivery of the infrastructure.
        oand_m_contractor: Optional[Union[list[str], Series[str], str]]
            Name of the company responsible for operations and maintenance (O&M) of the project. This entity manages day-to-day functioning, repairs, and ongoing performance.
        oand_m_contract_start_date: Optional[date]
            Full date when the operations and maintenance contract is scheduled to begin or was initiated. Used to establish the operational responsibility timeline. (MM/DD/YYYY)
        oand_m_contract_start_date_lt: Optional[date]
            Filter records where oand m contract start date is less than the supplied date.
        oand_m_contract_start_date_lte: Optional[date]
            Filter records where oand m contract start date is less than or equal to the supplied date.
        oand_m_contract_start_date_gt: Optional[date]
            Filter records where oand m contract start date is greater than the supplied date.
        oand_m_contract_start_date_gte: Optional[date]
            Filter records where oand m contract start date is greater than or equal to the supplied date.
        oand_m_duration_year: Optional[Union[list[str], Series[str], str]]
            Duration (in years) of the operations and maintenance (O&M) contract.
        oand_m_contract_end_date: Optional[date]
            Full date when the operations and maintenance (O&M) contract is scheduled to end. Calculated by adding the duration in years to the contract start date. (MM/DD/YYYY)
        oand_m_contract_end_date_lt: Optional[date]
            Filter records where oand m contract end date is less than the supplied date.
        oand_m_contract_end_date_lte: Optional[date]
            Filter records where oand m contract end date is less than or equal to the supplied date.
        oand_m_contract_end_date_gt: Optional[date]
            Filter records where oand m contract end date is greater than the supplied date.
        oand_m_contract_end_date_gte: Optional[date]
            Filter records where oand m contract end date is greater than or equal to the supplied date.
        primary_owner: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies designated as the primary owner of the entity (e.g., factory, port, or project). This entity is allocated a share of the associated capacity and typically plays a lead role in development, operation, or strategic control.
        primary_owner_share: Optional[Union[list[str], Series[str], str]]
            Comma-separated numeric values indicating the ownership share (%) allocated to each primary owner of the entity (e.g., factory, port, or project). The order of values must match the order of primary owners listed. Field may be left blank if ownership is equally distributed or unknown.
        other_owner: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies identified as secondary owners or stakeholders in the entity (e.g., factory, port, or project). These entities do not receive any allocation of the associated capacity but may participate in development, financing, or shared control.
        legacy_owner: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies previously designated as owner(s) of the entity (e.g., factory, port, or project). Used to capture historical ownership information no longer active in the current period.
        offtake_name: Optional[Union[list[str], Series[str], str]]
            Name assigned to the offtake contract. Includes distinguishing details to uniquely identify the contract
        wind_turbine_supplier: Optional[Union[list[str], Series[str], str]]
            Name of the company supplying the wind turbines under the order. Represents the OEM responsible for fulfillment of the order.
        wind_turbine_configuration: Optional[Union[list[str], Series[str], str]]
            Captures the unique combination of rotor diameter and nominal rating of a wind turbine. Used to distinguish between turbines with flexible ratings or customized variants under a shared model.
        wind_turbine_platform: Optional[Union[list[str], Series[str], str]]
            Reference field capturing the standardized turbine platform family to which the model belongs (e.g., GE Cypress, Nordex Delta4000). Enables grouping of related models by platform lineage and design.
        wind_turbine_quantity_units: Optional[Union[list[str], Series[str], str]]
            Number of wind turbine units associated with the record. Typically used in combination with nominal rating to compute total installed or ordered capacity.
        wind_turbine_nominal_rating_megawatt: Optional[Union[list[str], Series[str], str]]
            Nominal power rating (in megawatts) of the wind turbine configuration. Used in capacity calculations across project and contract records.
        wind_turbine_rotor_diameter_meter: Optional[Union[list[str], Series[str], str]]
            Final rotor diameter value (in meters) derived from either reference or manually filled inputs. Used as the authoritative field for analysis.
        wind_turbine_hub_height_meter: Optional[Union[list[str], Series[str], str]]
            Hub height or tower height (in meters) specified for the wind turbine.
        wind_turbine_specific_power_watts_per_square_meter: Optional[Union[list[str], Series[str], str]]
            Specific power of the ordered turbine model, measured in watts per square meter of swept area. Used to assess turbine suitability for different wind regimes and IEC classes.
        wind_turbine_nominal_rating_segment: Optional[Union[list[str], Series[str], str]]
            Classification of the turbine’s nominal power rating into predefined capacity segments (e.g., 3–3.99 MW, 4–4.99 MW, etc.). Used to group turbine orders by power class.
        wind_turbine_rotor_diameter_segment: Optional[Union[list[str], Series[str], str]]
            Classification of the turbine’s rotor diameter into predefined size segments (e.g., 120–139 m, 140–159 m, etc.). Used to group turbine orders by rotor diameter size.
        wind_turbine_specific_power_segment: Optional[Union[list[str], Series[str], str]]
            Classification of the turbine’s specific power into predefined buckets (e.g., <200, 200–229, 230–259 W/m², etc.). Helps evaluate design characteristics.
        created_time: Optional[date]
            Timestamp indicating when the factory record was first created in the system. Important for version tracking, internal audits, and source accountability.
        created_time_lt: Optional[date]
            Filter records where created time is less than the supplied date.
        created_time_lte: Optional[date]
            Filter records where created time is less than or equal to the supplied date.
        created_time_gt: Optional[date]
            Filter records where created time is greater than the supplied date.
        created_time_gte: Optional[date]
            Filter records where created time is greater than or equal to the supplied date.
        modified_time: Optional[date]
            Timestamp of the most recent update made to the factory record. Ensures traceability of changes.
        modified_time_lt: Optional[date]
            Filter records where modified time is less than the supplied date.
        modified_time_lte: Optional[date]
            Filter records where modified time is less than or equal to the supplied date.
        modified_time_gt: Optional[date]
            Filter records where modified time is greater than the supplied date.
        modified_time_gte: Optional[date]
            Filter records where modified time is greater than or equal to the supplied date.
        filter_exp: Optional[str]
            Optional filter expression appended to filters generated from the other arguments.
        page: int
            Page number to retrieve.
        page_size: int
            Maximum number of records to retrieve per page.
        raw: bool
            When True, return the raw requests Response instead of a DataFrame.
        paginate: bool
            When True, retrieve all available pages.

        Returns
        -------
        DataFrame or Response
            A normalized pandas DataFrame, or the raw response when ``raw=True``."""
        filter_params: list[str] = []
        filter_params.append(list_to_filter("projectName", project_name))
        filter_params.append(list_to_filter("projectNameNative", project_name_native))
        filter_params.append(list_to_filter("projectPhase", project_phase))
        filter_params.append(list_to_filter("projectNameFull", project_name_full))
        filter_params.append(list_to_filter("recordID", record_id))
        filter_params.append(list_to_filter("technology", technology))
        filter_params.append(list_to_filter("technologyMajor", technology_major))
        filter_params.append(
            list_to_filter("technologiesPresent", technologies_present)
        )
        filter_params.append(list_to_filter("isHybridProject", is_hybrid_project))
        filter_params.append(list_to_filter("tenderName", tender_name))
        filter_params.append(list_to_filter("isTenderedProject", is_tendered_project))
        filter_params.append(list_to_filter("geography", geography))
        filter_params.append(list_to_filter("isoRtoRegion", iso_rto_region))
        filter_params.append(list_to_filter("regionMinor", region_minor))
        filter_params.append(list_to_filter("regionMajor", region_major))
        filter_params.append(list_to_filter("stateProvince", state_province))
        filter_params.append(list_to_filter("cityCounty", city_county))
        filter_params.append(list_to_filter("latitude", latitude))
        filter_params.append(list_to_filter("longitude", longitude))
        filter_params.append(list_to_filter("projectStatus", project_status))
        filter_params.append(list_to_filter("projectStatusMajor", project_status_major))
        filter_params.append(list_to_filter("projectCapacityUOM", project_capacity_uom))
        filter_params.append(list_to_filter("projectCapacityAC", project_capacity_ac))
        filter_params.append(list_to_filter("dateAnnounced", date_announced))
        if date_announced_lt is not None:
            filter_params.append(f'dateAnnounced < "{date_announced_lt}"')
        if date_announced_lte is not None:
            filter_params.append(f'dateAnnounced <= "{date_announced_lte}"')
        if date_announced_gt is not None:
            filter_params.append(f'dateAnnounced > "{date_announced_gt}"')
        if date_announced_gte is not None:
            filter_params.append(f'dateAnnounced >= "{date_announced_gte}"')
        filter_params.append(list_to_filter("yearAnnounced", year_announced))
        filter_params.append(
            list_to_filter("datePermittingCompletion", date_permitting_completion)
        )
        if date_permitting_completion_lt is not None:
            filter_params.append(
                f'datePermittingCompletion < "{date_permitting_completion_lt}"'
            )
        if date_permitting_completion_lte is not None:
            filter_params.append(
                f'datePermittingCompletion <= "{date_permitting_completion_lte}"'
            )
        if date_permitting_completion_gt is not None:
            filter_params.append(
                f'datePermittingCompletion > "{date_permitting_completion_gt}"'
            )
        if date_permitting_completion_gte is not None:
            filter_params.append(
                f'datePermittingCompletion >= "{date_permitting_completion_gte}"'
            )
        filter_params.append(list_to_filter("dateFinanced", date_financed))
        if date_financed_lt is not None:
            filter_params.append(f'dateFinanced < "{date_financed_lt}"')
        if date_financed_lte is not None:
            filter_params.append(f'dateFinanced <= "{date_financed_lte}"')
        if date_financed_gt is not None:
            filter_params.append(f'dateFinanced > "{date_financed_gt}"')
        if date_financed_gte is not None:
            filter_params.append(f'dateFinanced >= "{date_financed_gte}"')
        filter_params.append(list_to_filter("dateConstruction", date_construction))
        if date_construction_lt is not None:
            filter_params.append(f'dateConstruction < "{date_construction_lt}"')
        if date_construction_lte is not None:
            filter_params.append(f'dateConstruction <= "{date_construction_lte}"')
        if date_construction_gt is not None:
            filter_params.append(f'dateConstruction > "{date_construction_gt}"')
        if date_construction_gte is not None:
            filter_params.append(f'dateConstruction >= "{date_construction_gte}"')
        filter_params.append(list_to_filter("dateCompleted", date_completed))
        if date_completed_lt is not None:
            filter_params.append(f'dateCompleted < "{date_completed_lt}"')
        if date_completed_lte is not None:
            filter_params.append(f'dateCompleted <= "{date_completed_lte}"')
        if date_completed_gt is not None:
            filter_params.append(f'dateCompleted > "{date_completed_gt}"')
        if date_completed_gte is not None:
            filter_params.append(f'dateCompleted >= "{date_completed_gte}"')
        filter_params.append(list_to_filter("dateOnline", date_online))
        if date_online_lt is not None:
            filter_params.append(f'dateOnline < "{date_online_lt}"')
        if date_online_lte is not None:
            filter_params.append(f'dateOnline <= "{date_online_lte}"')
        if date_online_gt is not None:
            filter_params.append(f'dateOnline > "{date_online_gt}"')
        if date_online_gte is not None:
            filter_params.append(f'dateOnline >= "{date_online_gte}"')
        filter_params.append(list_to_filter("yearOnline", year_online))
        filter_params.append(list_to_filter("dateOffline", date_offline))
        if date_offline_lt is not None:
            filter_params.append(f'dateOffline < "{date_offline_lt}"')
        if date_offline_lte is not None:
            filter_params.append(f'dateOffline <= "{date_offline_lte}"')
        if date_offline_gt is not None:
            filter_params.append(f'dateOffline > "{date_offline_gt}"')
        if date_offline_gte is not None:
            filter_params.append(f'dateOffline >= "{date_offline_gte}"')
        filter_params.append(list_to_filter("yearOffline", year_offline))
        filter_params.append(list_to_filter("investmentCurrency", investment_currency))
        filter_params.append(list_to_filter("investmentValue", investment_value))
        filter_params.append(list_to_filter("investmentUSDValue", investment_usd_value))
        filter_params.append(
            list_to_filter("capexSupportSchemeName", capex_support_scheme_name)
        )
        filter_params.append(list_to_filter("hasCapexSupport", has_capex_support))
        filter_params.append(list_to_filter("financingCurrency", financing_currency))
        filter_params.append(list_to_filter("financingValue", financing_value))
        filter_params.append(list_to_filter("financingUSDValue", financing_usd_value))
        filter_params.append(list_to_filter("financingProvider", financing_provider))
        filter_params.append(list_to_filter("fundingCurrency", funding_currency))
        filter_params.append(list_to_filter("fundingValue", funding_value))
        filter_params.append(list_to_filter("fundingUSDValue", funding_usd_value))
        filter_params.append(list_to_filter("fundingProvider", funding_provider))
        filter_params.append(
            list_to_filter("projectSPVCompanyName", project_spv_company_name)
        )
        filter_params.append(list_to_filter("developer", developer))
        filter_params.append(list_to_filter("operator", operator))
        filter_params.append(list_to_filter("epcContractor", epc_contractor))
        filter_params.append(list_to_filter("oandMContractor", oand_m_contractor))
        filter_params.append(
            list_to_filter("oandMContractStartDate", oand_m_contract_start_date)
        )
        if oand_m_contract_start_date_lt is not None:
            filter_params.append(
                f'oandMContractStartDate < "{oand_m_contract_start_date_lt}"'
            )
        if oand_m_contract_start_date_lte is not None:
            filter_params.append(
                f'oandMContractStartDate <= "{oand_m_contract_start_date_lte}"'
            )
        if oand_m_contract_start_date_gt is not None:
            filter_params.append(
                f'oandMContractStartDate > "{oand_m_contract_start_date_gt}"'
            )
        if oand_m_contract_start_date_gte is not None:
            filter_params.append(
                f'oandMContractStartDate >= "{oand_m_contract_start_date_gte}"'
            )
        filter_params.append(list_to_filter("oandMDurationYear", oand_m_duration_year))
        filter_params.append(
            list_to_filter("oandMContractEndDate", oand_m_contract_end_date)
        )
        if oand_m_contract_end_date_lt is not None:
            filter_params.append(
                f'oandMContractEndDate < "{oand_m_contract_end_date_lt}"'
            )
        if oand_m_contract_end_date_lte is not None:
            filter_params.append(
                f'oandMContractEndDate <= "{oand_m_contract_end_date_lte}"'
            )
        if oand_m_contract_end_date_gt is not None:
            filter_params.append(
                f'oandMContractEndDate > "{oand_m_contract_end_date_gt}"'
            )
        if oand_m_contract_end_date_gte is not None:
            filter_params.append(
                f'oandMContractEndDate >= "{oand_m_contract_end_date_gte}"'
            )
        filter_params.append(list_to_filter("primaryOwner", primary_owner))
        filter_params.append(list_to_filter("primaryOwnerShare", primary_owner_share))
        filter_params.append(list_to_filter("otherOwner", other_owner))
        filter_params.append(list_to_filter("legacyOwner", legacy_owner))
        filter_params.append(list_to_filter("offtakeName", offtake_name))
        filter_params.append(
            list_to_filter("windTurbineSupplier", wind_turbine_supplier)
        )
        filter_params.append(
            list_to_filter("windTurbineConfiguration", wind_turbine_configuration)
        )
        filter_params.append(
            list_to_filter("windTurbinePlatform", wind_turbine_platform)
        )
        filter_params.append(
            list_to_filter("windTurbineQuantityUnits", wind_turbine_quantity_units)
        )
        filter_params.append(
            list_to_filter(
                "windTurbineNominalRatingMegawatt", wind_turbine_nominal_rating_megawatt
            )
        )
        filter_params.append(
            list_to_filter(
                "windTurbineRotorDiameterMeter", wind_turbine_rotor_diameter_meter
            )
        )
        filter_params.append(
            list_to_filter("windTurbineHubHeightMeter", wind_turbine_hub_height_meter)
        )
        filter_params.append(
            list_to_filter(
                "windTurbineSpecificPowerWattsPerSquareMeter",
                wind_turbine_specific_power_watts_per_square_meter,
            )
        )
        filter_params.append(
            list_to_filter(
                "windTurbineNominalRatingSegment", wind_turbine_nominal_rating_segment
            )
        )
        filter_params.append(
            list_to_filter(
                "windTurbineRotorDiameterSegment", wind_turbine_rotor_diameter_segment
            )
        )
        filter_params.append(
            list_to_filter(
                "windTurbineSpecificPowerSegment", wind_turbine_specific_power_segment
            )
        )
        filter_params.append(list_to_filter("createdTime", created_time))
        if created_time_lt is not None:
            filter_params.append(f'createdTime < "{created_time_lt}"')
        if created_time_lte is not None:
            filter_params.append(f'createdTime <= "{created_time_lte}"')
        if created_time_gt is not None:
            filter_params.append(f'createdTime > "{created_time_gt}"')
        if created_time_gte is not None:
            filter_params.append(f'createdTime >= "{created_time_gte}"')
        filter_params.append(list_to_filter("modifiedTime", modified_time))
        if modified_time_lt is not None:
            filter_params.append(f'modifiedTime < "{modified_time_lt}"')
        if modified_time_lte is not None:
            filter_params.append(f'modifiedTime <= "{modified_time_lte}"')
        if modified_time_gt is not None:
            filter_params.append(f'modifiedTime > "{modified_time_gt}"')
        if modified_time_gte is not None:
            filter_params.append(f'modifiedTime >= "{modified_time_gte}"')
        filter_params = [fp for fp in filter_params if fp != ""]
        if filter_exp is None:
            filter_exp = " AND ".join(filter_params)
        elif filter_params:
            filter_exp = " AND ".join(filter_params) + " AND (" + filter_exp + ")"
        params = {"page": page, "pageSize": page_size, "filter": filter_exp}
        return get_data(
            path="analytics/cet/projects/v1/onshore-wind",
            params=params,
            df_fn=self._convert_to_df,
            raw=raw,
            paginate=paginate,
        )

    def get_offshore_wind(
        self,
        *,
        project_name: Optional[Union[list[str], Series[str], str]] = None,
        project_name_native: Optional[Union[list[str], Series[str], str]] = None,
        project_phase: Optional[Union[list[str], Series[str], str]] = None,
        project_name_full: Optional[Union[list[str], Series[str], str]] = None,
        record_id: Optional[Union[list[str], Series[str], str]] = None,
        technology: Optional[Union[list[str], Series[str], str]] = None,
        technology_major: Optional[Union[list[str], Series[str], str]] = None,
        technologies_present: Optional[Union[list[str], Series[str], str]] = None,
        is_hybrid_project: Optional[Union[list[str], Series[str], str]] = None,
        tender_name: Optional[Union[list[str], Series[str], str]] = None,
        is_tendered_project: Optional[Union[list[str], Series[str], str]] = None,
        geography: Optional[Union[list[str], Series[str], str]] = None,
        iso_rto_region: Optional[Union[list[str], Series[str], str]] = None,
        region_minor: Optional[Union[list[str], Series[str], str]] = None,
        region_major: Optional[Union[list[str], Series[str], str]] = None,
        state_province: Optional[Union[list[str], Series[str], str]] = None,
        city_county: Optional[Union[list[str], Series[str], str]] = None,
        latitude: Optional[Union[list[str], Series[str], str]] = None,
        longitude: Optional[Union[list[str], Series[str], str]] = None,
        project_status: Optional[Union[list[str], Series[str], str]] = None,
        project_status_major: Optional[Union[list[str], Series[str], str]] = None,
        project_capacity_uom: Optional[Union[list[str], Series[str], str]] = None,
        project_capacity_ac: Optional[Union[list[str], Series[str], str]] = None,
        date_announced: Optional[date] = None,
        date_announced_lt: Optional[date] = None,
        date_announced_lte: Optional[date] = None,
        date_announced_gt: Optional[date] = None,
        date_announced_gte: Optional[date] = None,
        year_announced: Optional[Union[list[str], Series[str], str]] = None,
        date_permitting_completion: Optional[date] = None,
        date_permitting_completion_lt: Optional[date] = None,
        date_permitting_completion_lte: Optional[date] = None,
        date_permitting_completion_gt: Optional[date] = None,
        date_permitting_completion_gte: Optional[date] = None,
        date_financed: Optional[date] = None,
        date_financed_lt: Optional[date] = None,
        date_financed_lte: Optional[date] = None,
        date_financed_gt: Optional[date] = None,
        date_financed_gte: Optional[date] = None,
        date_construction: Optional[date] = None,
        date_construction_lt: Optional[date] = None,
        date_construction_lte: Optional[date] = None,
        date_construction_gt: Optional[date] = None,
        date_construction_gte: Optional[date] = None,
        date_completed: Optional[date] = None,
        date_completed_lt: Optional[date] = None,
        date_completed_lte: Optional[date] = None,
        date_completed_gt: Optional[date] = None,
        date_completed_gte: Optional[date] = None,
        date_online: Optional[date] = None,
        date_online_lt: Optional[date] = None,
        date_online_lte: Optional[date] = None,
        date_online_gt: Optional[date] = None,
        date_online_gte: Optional[date] = None,
        year_online: Optional[Union[list[str], Series[str], str]] = None,
        date_offline: Optional[date] = None,
        date_offline_lt: Optional[date] = None,
        date_offline_lte: Optional[date] = None,
        date_offline_gt: Optional[date] = None,
        date_offline_gte: Optional[date] = None,
        year_offline: Optional[Union[list[str], Series[str], str]] = None,
        investment_currency: Optional[Union[list[str], Series[str], str]] = None,
        investment_value: Optional[Union[list[str], Series[str], str]] = None,
        investment_usd_value: Optional[Union[list[str], Series[str], str]] = None,
        capex_support_scheme_name: Optional[Union[list[str], Series[str], str]] = None,
        has_capex_support: Optional[Union[list[str], Series[str], str]] = None,
        financing_currency: Optional[Union[list[str], Series[str], str]] = None,
        financing_value: Optional[Union[list[str], Series[str], str]] = None,
        financing_usd_value: Optional[Union[list[str], Series[str], str]] = None,
        financing_provider: Optional[Union[list[str], Series[str], str]] = None,
        funding_currency: Optional[Union[list[str], Series[str], str]] = None,
        funding_value: Optional[Union[list[str], Series[str], str]] = None,
        funding_usd_value: Optional[Union[list[str], Series[str], str]] = None,
        funding_provider: Optional[Union[list[str], Series[str], str]] = None,
        project_spv_company_name: Optional[Union[list[str], Series[str], str]] = None,
        developer: Optional[Union[list[str], Series[str], str]] = None,
        operator: Optional[Union[list[str], Series[str], str]] = None,
        epc_contractor: Optional[Union[list[str], Series[str], str]] = None,
        oand_m_contractor: Optional[Union[list[str], Series[str], str]] = None,
        oand_m_contract_start_date: Optional[date] = None,
        oand_m_contract_start_date_lt: Optional[date] = None,
        oand_m_contract_start_date_lte: Optional[date] = None,
        oand_m_contract_start_date_gt: Optional[date] = None,
        oand_m_contract_start_date_gte: Optional[date] = None,
        oand_m_duration_year: Optional[Union[list[str], Series[str], str]] = None,
        oand_m_contract_end_date: Optional[date] = None,
        oand_m_contract_end_date_lt: Optional[date] = None,
        oand_m_contract_end_date_lte: Optional[date] = None,
        oand_m_contract_end_date_gt: Optional[date] = None,
        oand_m_contract_end_date_gte: Optional[date] = None,
        primary_owner: Optional[Union[list[str], Series[str], str]] = None,
        primary_owner_share: Optional[Union[list[str], Series[str], str]] = None,
        other_owner: Optional[Union[list[str], Series[str], str]] = None,
        legacy_owner: Optional[Union[list[str], Series[str], str]] = None,
        offtake_name: Optional[Union[list[str], Series[str], str]] = None,
        wind_turbine_supplier: Optional[Union[list[str], Series[str], str]] = None,
        wind_turbine_configuration: Optional[Union[list[str], Series[str], str]] = None,
        wind_turbine_platform: Optional[Union[list[str], Series[str], str]] = None,
        wind_turbine_quantity_units: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_turbine_nominal_rating_megawatt: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_turbine_rotor_diameter_meter: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_turbine_hub_height_meter: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_turbine_specific_power_watts_per_square_meter: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_turbine_nominal_rating_segment: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_turbine_rotor_diameter_segment: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_turbine_specific_power_segment: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_of_project_siting_waterbody: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_of_project_site_area_sq_km: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_of_project_depth_min_meter: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_of_project_water_depth_max_meter: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_of_project_distance_to_shore_min_meter: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_of_project_distance_to_shore_max_meter: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_of_project_installation_port_value: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_of_project_maintenance_port_value: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_of_project_equipment_supply_port_value: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_of_project_foundation_type_major: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_of_project_foundation_type_minor: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_of_project_foundation_quantity_unit: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_of_project_foundation_mass_ton: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_of_project_foundation_length_meter: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_of_project_foundation_diameter_meter: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_of_project_foundation_supplier: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_of_project_foundation_installer: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_of_project_transition_piece_quantity_unit: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_of_project_transition_piece_mass_ton: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_of_project_transition_piece_length_meter: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_of_project_transition_piece_diameter_meter: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_of_project_transition_piece_supplier: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_of_project_transition_piece_installer: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_of_project_array_cable_length_meter: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_of_project_array_cable_voltage_kv: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_of_project_array_cable_supplier: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_of_project_array_cable_installer: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_of_project_export_cable_length_meter: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_of_project_export_cable_voltage_kv: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_of_project_export_cable_current_type: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_of_project_export_cable_supplier: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_of_project_export_cable_installer: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_of_project_subfoundation_quantity_unit: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_of_project_subfoundation_mass_ton: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_of_project_subfoundation_length_meter: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_of_project_subfoundation_type_major: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_of_project_subfoundation_type_minor: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_of_project_subfoundation_supplier: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_of_project_subfoundation_installer: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_of_project_subtopside_quantity_units: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_of_project_subtopside_mass_ton: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_of_project_subtopside_voltage_kv: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_of_project_subtopside_supplier: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_of_project_subtopside_installer: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_of_project_transmission_scope: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_of_project_transmission_system_name: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_of_project_transmission_converter_name: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_of_project_transmission_owner: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        wind_of_project_transmission_operator: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        created_time: Optional[date] = None,
        created_time_lt: Optional[date] = None,
        created_time_lte: Optional[date] = None,
        created_time_gt: Optional[date] = None,
        created_time_gte: Optional[date] = None,
        modified_time: Optional[date] = None,
        modified_time_lt: Optional[date] = None,
        modified_time_lte: Optional[date] = None,
        modified_time_gt: Optional[date] = None,
        modified_time_gte: Optional[date] = None,
        filter_exp: Optional[str] = None,
        page: int = 1,
        page_size: int = 5000,
        raw: bool = False,
        paginate: bool = False,
    ) -> Union[DataFrame, Response]:
        """Get data from the offshore-wind dataset (Offshore Wind Projects).

        Table of key data points relating to offshore wind power plants, including information on location, capacity, stakeholders, technology, status and more.

        Parameters
        ----------
        project_name: Optional[Union[list[str], Series[str], str]]
            Official or publicly known name of the project. Used for project-level tracking and correlation with asset databases.
        project_name_native: Optional[Union[list[str], Series[str], str]]
            Native or local-language version of the project name, if applicable. Supports regional context and enhances recognition in non-English-speaking markets.
        project_phase: Optional[Union[list[str], Series[str], str]]
            Indicates the specific stage or phase of the project’s development, such as Phase 1, Phase 2, Pilot, or Expansion. For instance it helps differentiate between multiple phases within a single wind farm or cluster.
        project_name_full: Optional[Union[list[str], Series[str], str]]
            Extended full name of the project created by amalgamating the project name with the project phase.
        record_id: Optional[Union[list[str], Series[str], str]]
            A unique alphanumeric identifier assigned to each record using internal naming conventions. The format ensures consistency, deduplication, and cross-system integration. Each ID includes a team/source prefix (e.g., CET), a technology tag (e.g., ESS, WIND, PV), a concept label indicating asset type (e.g., PROJ for project, FAC for factory), and a sequential numeric code (e.g., CETPROJSMR8, CETESSFAC1194)
        technology: Optional[Union[list[str], Series[str], str]]
            The primary energy generation, storage, transmission, or conversion technology associated with the asset or facility.
        technology_major: Optional[Union[list[str], Series[str], str]]
            The top-level category representing the hierarchical parent of the specific technology. It provides a generalized classification of the asset's function within the energy system (e.g., power generation, energy storage, hydrogen production)
        technologies_present: Optional[Union[list[str], Series[str], str]]
            Field listing all technologies deployed within the hybrid project (e.g., Wind, Solar, Energy Storage, Hydrogen). Enables multi-technology tracking and categorization.
        is_hybrid_project: Optional[Union[list[str], Series[str], str]]
            Binary flag (Yes/No) indicating whether the project integrates multiple technologies (e.g., wind-solar hybrid, wind-storage hybrid). Used to identify hybridization in project architecture.
        tender_name: Optional[Union[list[str], Series[str], str]]
            Name of the tender associated with the project.
        is_tendered_project: Optional[Union[list[str], Series[str], str]]
            Indicator of whether the project has gone through a formal tendering process.
        geography: Optional[Union[list[str], Series[str], str]]
            Official S&P Global Ontology classification for geography and regions
        iso_rto_region: Optional[Union[list[str], Series[str], str]]
            Indicates the Independent System Operator (ISO) or Regional Transmission Organization (RTO) jurisdiction the project falls under. Primarily used for U.S.-based projects to classify grid connectivity zones such as PJM, ERCOT, MISO, CAISO, etc. Enables transmission-level segmentation and regulatory analysis.
        region_minor: Optional[Union[list[str], Series[str], str]]
            Subregional grouping derived from Geography to enable structured aggregation and analysis. Examples: Southeast Asia, Central Europe, East Africa.
        region_major: Optional[Union[list[str], Series[str], str]]
            High-level macro-region associated with the Geography, used for global rollups and strategic segmentation. Examples: Asia Pacific, Europe, Middle East & Africa, Americas.
        state_province: Optional[Union[list[str], Series[str], str]]
            Name of the state, province, or equivalent first-level administrative division associated with the geography.
        city_county: Optional[Union[list[str], Series[str], str]]
            Name of the city, municipality, or county where the entity (e.g., factory, plant, project site) is located.
        latitude: Optional[Union[list[str], Series[str], str]]
            Latitude coordinate of the asset location, stored in decimal format.
        longitude: Optional[Union[list[str], Series[str], str]]
            Longitude coordinate of the factory location, stored in decimal format.
        project_status: Optional[Union[list[str], Series[str], str]]
            Granular lifecycle status of the project based on public disclosures or internal tracking. Values reflect specific development stages such as “Announced,” “Permitted,” “Under Construction,” “Operational,” or “Decommissioned.” Serves as the base for categorization into broader lifecycle groups.
        project_status_major: Optional[Union[list[str], Series[str], str]]
            Standardized parent category that groups granular project statuses into broader lifecycle stages such as “Planned,” “Construction,” “Operating,” or “Retired.” Used for simplified filtering and high-level comparison across technologies and geographies.
        project_capacity_uom: Optional[Union[list[str], Series[str], str]]
            Reference to the official S&P Global Ontology unit of measure (e.g., megawatts, metric tons).
        project_capacity_ac: Optional[Union[list[str], Series[str], str]]
            Total installed or planned project capacity measured in megawatts (MW), using the alternating current (AC) rating. This field reflects the grid-facing capacity and is used including in interconnection planning, and capacity market analysis.
        date_announced: Optional[date]
            Full date when the entity (e.g., factory, asset, equipment supply contract, or project) was publicly announced or disclosed by a stakeholder. (DD/MM/YYYY)
        date_announced_lt: Optional[date]
            Filter records where date announced is less than the supplied date.
        date_announced_lte: Optional[date]
            Filter records where date announced is less than or equal to the supplied date.
        date_announced_gt: Optional[date]
            Filter records where date announced is greater than the supplied date.
        date_announced_gte: Optional[date]
            Filter records where date announced is greater than or equal to the supplied date.
        year_announced: Optional[Union[list[str], Series[str], str]]
            Calendar year in which the entity (e.g., factory, asset, equipment supply contract, or project) was publicly announced. (YYYY)
        date_permitting_completion: Optional[date]
            Full date when the project completed all required permitting or regulatory approvals. Indicates regulatory readiness to proceed to financing or construction. (MM/DD/YYYY)
        date_permitting_completion_lt: Optional[date]
            Filter records where date permitting completion is less than the supplied date.
        date_permitting_completion_lte: Optional[date]
            Filter records where date permitting completion is less than or equal to the supplied date.
        date_permitting_completion_gt: Optional[date]
            Filter records where date permitting completion is greater than the supplied date.
        date_permitting_completion_gte: Optional[date]
            Filter records where date permitting completion is greater than or equal to the supplied date.
        date_financed: Optional[date]
            Full date when the project achieved financial close or secured binding financing commitments. Used to mark the start of execution phase. (MM/DD/YYYY)
        date_financed_lt: Optional[date]
            Filter records where date financed is less than the supplied date.
        date_financed_lte: Optional[date]
            Filter records where date financed is less than or equal to the supplied date.
        date_financed_gt: Optional[date]
            Filter records where date financed is greater than the supplied date.
        date_financed_gte: Optional[date]
            Filter records where date financed is greater than or equal to the supplied date.
        date_construction: Optional[date]
            Full date when construction or physical build-out of the entity (e.g., factory, asset, project) commenced. Typically marks the start of civil works or infrastructure installation. (DD/MM/YYYY)
        date_construction_lt: Optional[date]
            Filter records where date construction is less than the supplied date.
        date_construction_lte: Optional[date]
            Filter records where date construction is less than or equal to the supplied date.
        date_construction_gt: Optional[date]
            Filter records where date construction is greater than the supplied date.
        date_construction_gte: Optional[date]
            Filter records where date construction is greater than or equal to the supplied date.
        date_completed: Optional[date]
            Full date when major construction activities for the project were completed. May precede grid interconnection or commissioning. (MM/DD/YYYY)
        date_completed_lt: Optional[date]
            Filter records where date completed is less than the supplied date.
        date_completed_lte: Optional[date]
            Filter records where date completed is less than or equal to the supplied date.
        date_completed_gt: Optional[date]
            Filter records where date completed is greater than the supplied date.
        date_completed_gte: Optional[date]
            Filter records where date completed is greater than or equal to the supplied date.
        date_online: Optional[date]
            Full date when the project was commissioned and began generating power or delivering product or equipment. Used to confirm the start date for commercial operations.
        date_online_lt: Optional[date]
            Filter records where date online is less than the supplied date.
        date_online_lte: Optional[date]
            Filter records where date online is less than or equal to the supplied date.
        date_online_gt: Optional[date]
            Filter records where date online is greater than the supplied date.
        date_online_gte: Optional[date]
            Filter records where date online is greater than or equal to the supplied date.
        year_online: Optional[Union[list[str], Series[str], str]]
            Calendar year in which the entity (e.g., factory, asset, project) became operational or entered into service. (YYYY)
        date_offline: Optional[date]
            Full date when the entity (e.g., factory, asset, project) ceased operations, was decommissioned, or formally retired. (DD/MM/YYYY)
        date_offline_lt: Optional[date]
            Filter records where date offline is less than the supplied date.
        date_offline_lte: Optional[date]
            Filter records where date offline is less than or equal to the supplied date.
        date_offline_gt: Optional[date]
            Filter records where date offline is greater than the supplied date.
        date_offline_gte: Optional[date]
            Filter records where date offline is greater than or equal to the supplied date.
        year_offline: Optional[Union[list[str], Series[str], str]]
            Calendar year in which the entity (e.g., factory, asset, project) ceased operations, was decommissioned, or formally retired. (YYYY)
        investment_currency: Optional[Union[list[str], Series[str], str]]
            Reference to the official currency associated with the total investment value.
        investment_value: Optional[Union[list[str], Series[str], str]]
            Total investment value associated with the entity, expressed in the designated investment currency. Represents capital expenditure for establishment, procurement, or expansion activities.
        investment_usd_value: Optional[Union[list[str], Series[str], str]]
            Total investment value associated with the entity, expressed in the designated investment currency. Represents capital expenditure for establishment, procurement, or expansion activities.
        capex_support_scheme_name: Optional[Union[list[str], Series[str], str]]
            Name of the capital expenditure (CapEx) support scheme under which the project is funded or incentivized.
        has_capex_support: Optional[Union[list[str], Series[str], str]]
            Binary flag (Yes/No) indicating whether the project receives any capital expenditure (CAPEX) support
        financing_currency: Optional[Union[list[str], Series[str], str]]
            Reference to the official currency associated with the total investment value.
        financing_value: Optional[Union[list[str], Series[str], str]]
            Total financing value associated with the entity, expressed in the designated financing currency. Represents debt-based or repayable capital secured for construction, development, or procurement activities.
        financing_usd_value: Optional[Union[list[str], Series[str], str]]
            Total financing value associated with the entity, expressed in the designated financing currency. Represents debt-based or repayable capital secured for construction, development, or procurement activities.
        financing_provider: Optional[Union[list[str], Series[str], str]]
            Name of the company or financial institution providing financing for the entity (e.g., factory, port, or project). Represents a source of repayable capital such as loans, credit facilities, or structured finance instruments.
        funding_currency: Optional[Union[list[str], Series[str], str]]
            Reference to the official currency associated with the total funding value.
        funding_value: Optional[Union[list[str], Series[str], str]]
            Total funding value associated with the entity, expressed in the designated funding currency. Represents non-repayable capital received through grants, subsidies, or public programs that do not require financial return.
        funding_usd_value: Optional[Union[list[str], Series[str], str]]
            Total funding value associated with the entity, expressed in the designated funding currency. Represents non-repayable capital received through grants, subsidies, or public programs that do not require financial return.
        funding_provider: Optional[Union[list[str], Series[str], str]]
            Name of the organization or agency providing funding for the entity (e.g., factory, port, or project). Represents a source of non-repayable capital such as grants, subsidies, or public incentive programs.
        project_spv_company_name: Optional[Union[list[str], Series[str], str]]
            Name of the Special Purpose Vehicle (SPV) company established specifically for the development, ownership, or operation of the project. SPVs are commonly used for isolating project risks and facilitating financing structures.
        developer: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies responsible for developing the entity (e.g., project, factory, or asset). This field captures the entity that led or coordinated the development process.
        operator: Optional[Union[list[str], Series[str], str]]
            Name of the company responsible for operating the entity (e.g., factory, project, port). This entity oversees day-to-day management, execution, and operational activities.
        epc_contractor: Optional[Union[list[str], Series[str], str]]
            Name of the Engineering, Procurement, and Construction (EPC) contractor responsible for executing the project. This entity oversees turnkey delivery of the infrastructure.
        oand_m_contractor: Optional[Union[list[str], Series[str], str]]
            Name of the company responsible for operations and maintenance (O&M) of the project. This entity manages day-to-day functioning, repairs, and ongoing performance.
        oand_m_contract_start_date: Optional[date]
            Full date when the operations and maintenance contract is scheduled to begin or was initiated. Used to establish the operational responsibility timeline. (MM/DD/YYYY)
        oand_m_contract_start_date_lt: Optional[date]
            Filter records where oand m contract start date is less than the supplied date.
        oand_m_contract_start_date_lte: Optional[date]
            Filter records where oand m contract start date is less than or equal to the supplied date.
        oand_m_contract_start_date_gt: Optional[date]
            Filter records where oand m contract start date is greater than the supplied date.
        oand_m_contract_start_date_gte: Optional[date]
            Filter records where oand m contract start date is greater than or equal to the supplied date.
        oand_m_duration_year: Optional[Union[list[str], Series[str], str]]
            Duration (in years) of the operations and maintenance (O&M) contract.
        oand_m_contract_end_date: Optional[date]
            Full date when the operations and maintenance (O&M) contract is scheduled to end. Calculated by adding the duration in years to the contract start date. (MM/DD/YYYY)
        oand_m_contract_end_date_lt: Optional[date]
            Filter records where oand m contract end date is less than the supplied date.
        oand_m_contract_end_date_lte: Optional[date]
            Filter records where oand m contract end date is less than or equal to the supplied date.
        oand_m_contract_end_date_gt: Optional[date]
            Filter records where oand m contract end date is greater than the supplied date.
        oand_m_contract_end_date_gte: Optional[date]
            Filter records where oand m contract end date is greater than or equal to the supplied date.
        primary_owner: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies designated as the primary owner of the entity (e.g., factory, port, or project). This entity is allocated a share of the associated capacity and typically plays a lead role in development, operation, or strategic control.
        primary_owner_share: Optional[Union[list[str], Series[str], str]]
            Comma-separated numeric values indicating the ownership share (%) allocated to each primary owner of the entity (e.g., factory, port, or project). The order of values must match the order of primary owners listed. Field may be left blank if ownership is equally distributed or unknown.
        other_owner: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies identified as secondary owners or stakeholders in the entity (e.g., factory, port, or project). These entities do not receive any allocation of the associated capacity but may participate in development, financing, or shared control.
        legacy_owner: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies previously designated as owner(s) of the entity (e.g., factory, port, or project). Used to capture historical ownership information no longer active in the current period.
        offtake_name: Optional[Union[list[str], Series[str], str]]
            Name assigned to the offtake contract. Includes distinguishing details to uniquely identify the contract
        wind_turbine_supplier: Optional[Union[list[str], Series[str], str]]
            Name of the company supplying the wind turbines under the order. Represents the OEM responsible for fulfillment of the order.
        wind_turbine_configuration: Optional[Union[list[str], Series[str], str]]
            Captures the unique combination of rotor diameter and nominal rating of a wind turbine. Used to distinguish between turbines with flexible ratings or customized variants under a shared model.
        wind_turbine_platform: Optional[Union[list[str], Series[str], str]]
            Reference field capturing the standardized turbine platform family to which the model belongs (e.g., GE Cypress, Nordex Delta4000). Enables grouping of related models by platform lineage and design.
        wind_turbine_quantity_units: Optional[Union[list[str], Series[str], str]]
            Number of wind turbine units associated with the record. Typically used in combination with nominal rating to compute total installed or ordered capacity.
        wind_turbine_nominal_rating_megawatt: Optional[Union[list[str], Series[str], str]]
            Nominal power rating (in megawatts) of the wind turbine configuration. Used in capacity calculations across project and contract records.
        wind_turbine_rotor_diameter_meter: Optional[Union[list[str], Series[str], str]]
            Final rotor diameter value (in meters) derived from either reference or manually filled inputs. Used as the authoritative field for analysis.
        wind_turbine_hub_height_meter: Optional[Union[list[str], Series[str], str]]
            Hub height or tower height (in meters) specified for the wind turbine.
        wind_turbine_specific_power_watts_per_square_meter: Optional[Union[list[str], Series[str], str]]
            Specific power of the ordered turbine model, measured in watts per square meter of swept area. Used to assess turbine suitability for different wind regimes and IEC classes.
        wind_turbine_nominal_rating_segment: Optional[Union[list[str], Series[str], str]]
            Classification of the turbine’s nominal power rating into predefined capacity segments (e.g., 3–3.99 MW, 4–4.99 MW, etc.). Used to group turbine orders by power class.
        wind_turbine_rotor_diameter_segment: Optional[Union[list[str], Series[str], str]]
            Classification of the turbine’s rotor diameter into predefined size segments (e.g., 120–139 m, 140–159 m, etc.). Used to group turbine orders by rotor diameter size.
        wind_turbine_specific_power_segment: Optional[Union[list[str], Series[str], str]]
            Classification of the turbine’s specific power into predefined buckets (e.g., <200, 200–229, 230–259 W/m², etc.). Helps evaluate design characteristics.
        wind_of_project_siting_waterbody: Optional[Union[list[str], Series[str], str]]
            Name of the sea, ocean, gulf, or other major waterbody where the offshore wind project is located. Used to establish maritime context, siting characteristics, and spatial clustering of projects.
        wind_of_project_site_area_sq_km: Optional[Union[list[str], Series[str], str]]
            Estimated total site area of the offshore wind project in square kilometers. Represents the spatial footprint covered by turbine installations, cabling corridors, and project buffer zones.
        wind_of_project_depth_min_meter: Optional[Union[list[str], Series[str], str]]
            Minimum water depth (in meters) observed within the project boundary or lease area. Used for assessing technical requirements related to foundations, cabling, and installation vessels.
        wind_of_project_water_depth_max_meter: Optional[Union[list[str], Series[str], str]]
            Maximum water depth (in meters) observed within the project boundary or lease area. Used for assessing technical requirements related to foundations, cabling, and installation vessels.
        wind_of_project_distance_to_shore_min_meter: Optional[Union[list[str], Series[str], str]]
            Minimum distance (in meters) from the closest edge of the offshore wind project to the nearest shoreline. Captures spatial extent of offshore installations and helps define logistical reach for vessels and cabling.
        wind_of_project_distance_to_shore_max_meter: Optional[Union[list[str], Series[str], str]]
            Maximum distance (in meters) from the project boundary to the shoreline. Captures spatial extent of offshore installations and helps define logistical reach for vessels and cabling.
        wind_of_project_installation_port_value: Optional[Union[list[str], Series[str], str]]
            Reference field identifying the port used for turbine installation and component staging for the offshore wind project. Supports logistics tracking and infrastructure mapping.
        wind_of_project_maintenance_port_value: Optional[Union[list[str], Series[str], str]]
            Reference field identifying the port used for operations and maintenance (O&M) activities related to the offshore wind project. Supports logistics tracking and infrastructure mapping.
        wind_of_project_equipment_supply_port_value: Optional[Union[list[str], Series[str], str]]
            Reference field identifying the port used for supplying various major equipment utilized in the offshore wind project. Supports logistics tracking and infrastructure mapping.
        wind_of_project_foundation_type_major: Optional[Union[list[str], Series[str], str]]
            High-level classification of the foundation system used in the offshore wind project. Typical values include “Bottom-fixed” and “Floating.” Used to distinguish structural anchoring strategies across different site conditions.
        wind_of_project_foundation_type_minor: Optional[Union[list[str], Series[str], str]]
            Specific foundation design used in the offshore wind project, such as Monopile, Jacket, Suction Bucket, or Semi-submersible.
        wind_of_project_foundation_quantity_unit: Optional[Union[list[str], Series[str], str]]
            Number of wind turbine foundation units deployed or planned at the offshore wind project.
        wind_of_project_foundation_mass_ton: Optional[Union[list[str], Series[str], str]]
            Mass (in metric tons) of a single wind turbine foundation unit used in the offshore wind project. Represents indicative weight for installation logistics, vessel requirements, and port handling analysis.
        wind_of_project_foundation_length_meter: Optional[Union[list[str], Series[str], str]]
            Total length (in meters) of the wind turbine foundation structure below the waterline, including penetration into the seabed.
        wind_of_project_foundation_diameter_meter: Optional[Union[list[str], Series[str], str]]
            Outer diameter (in meters) of the primary vertical element of the wind turbine foundation (e.g., monopile or jacket leg).
        wind_of_project_foundation_supplier: Optional[Union[list[str], Series[str], str]]
            Name of the company responsible for supplying wind turbine foundations for the offshore wind project. This entity is typically contracted for manufacturing or delivery of monopiles, jackets, or other substructures.
        wind_of_project_foundation_installer: Optional[Union[list[str], Series[str], str]]
            Name of the company responsible for installing wind turbine foundations for the offshore wind project. This entity typically oversees transportation, lifting, and placement of monopiles, jackets, or other substructures at sea.
        wind_of_project_transition_piece_quantity_unit: Optional[Union[list[str], Series[str], str]]
            Number of wind turbine transition piece units deployed or planned at the offshore wind project.
        wind_of_project_transition_piece_mass_ton: Optional[Union[list[str], Series[str], str]]
            Mass (in metric tons) of a single wind turbine transition piece used in the offshore wind project. Represents indicative weight for installation logistics, vessel requirements, and port handling analysis.
        wind_of_project_transition_piece_length_meter: Optional[Union[list[str], Series[str], str]]
            Total length (in meters) of the wind turbine transition piece installed between the foundation and tower.
        wind_of_project_transition_piece_diameter_meter: Optional[Union[list[str], Series[str], str]]
            Outer diameter (in meters) of the cylindrical body of the wind turbine transition piece used in the offshore wind project.
        wind_of_project_transition_piece_supplier: Optional[Union[list[str], Series[str], str]]
            Name of the company responsible for supplying wind turbine transition pieces for the offshore wind project. Transition pieces are the intermediary structures connecting foundations (e.g., monopiles) to turbine towers or substations.
        wind_of_project_transition_piece_installer: Optional[Union[list[str], Series[str], str]]
            Name of the company responsible for installing wind turbine transition pieces in the offshore wind project. This entity performs marine operations to connect foundations with turbine towers or substations.
        wind_of_project_array_cable_length_meter: Optional[Union[list[str], Series[str], str]]
            Total length (in meters) of array cables planned or installed within the offshore wind project. Represents the internal cabling that connects turbines to offshore substations or collection points.
        wind_of_project_array_cable_voltage_kv: Optional[Union[list[str], Series[str], str]]
            Voltage rating (in kilovolts) of the array cable system used in the offshore wind project. Reflects electrical specification for intra-array transmission
        wind_of_project_array_cable_supplier: Optional[Union[list[str], Series[str], str]]
            Name of the company responsible for supplying array cables for the offshore wind project. This entity manufactures or provides medium-voltage cables used to connect turbines within the wind farm.
        wind_of_project_array_cable_installer: Optional[Union[list[str], Series[str], str]]
            Name of the company responsible for installing array cables at the offshore wind project. This entity carries out marine cable laying and interconnection between turbines within the project boundary.
        wind_of_project_export_cable_length_meter: Optional[Union[list[str], Series[str], str]]
            Total length (in meters) of export cables planned or installed in the offshore wind project. Represents the high-voltage transmission route from offshore substations to the onshore grid connection point.
        wind_of_project_export_cable_voltage_kv: Optional[Union[list[str], Series[str], str]]
            Voltage rating (in kilovolts) of the export cable system used in the offshore wind project. Reflects transmission-level voltage classification for grid interconnection.
        wind_of_project_export_cable_current_type: Optional[Union[list[str], Series[str], str]]
            Multi-select field indicating whether the offshore export cable system uses alternating current (AC), direct current (DC), or both. Enables classification of transmission architecture for the offshore wind project.
        wind_of_project_export_cable_supplier: Optional[Union[list[str], Series[str], str]]
            Name of the company supplying export cables for the offshore wind project. This entity provides the high-voltage subsea transmission cables used to connect the offshore substation to the onshore grid or interconnection point.
        wind_of_project_export_cable_installer: Optional[Union[list[str], Series[str], str]]
            Name of the company responsible for installing export cables for the offshore wind project. This entity performs the physical laying and connection of high-voltage subsea transmission cables linking offshore substations to the onshore grid or interconnection point.
        wind_of_project_subfoundation_quantity_unit: Optional[Union[list[str], Series[str], str]]
            Number of offshore substation foundation units deployed or planned in the offshore wind project. Includes fixed or floating foundations supporting electrical substations.
        wind_of_project_subfoundation_mass_ton: Optional[Union[list[str], Series[str], str]]
            Mass (in metric tons) of a single substation foundation unit. Used to estimate structural load, installation logistics, and port handling requirements.
        wind_of_project_subfoundation_length_meter: Optional[Union[list[str], Series[str], str]]
            Total structural length (in meters) of the substation foundation, including submerged sections and seabed penetration.
        wind_of_project_subfoundation_type_major: Optional[Union[list[str], Series[str], str]]
            High-level classification of the substation foundation system used in the offshore wind project. Typical values include “Bottom-fixed” and “Floating.” Used to distinguish structural anchoring strategies across different site conditions.
        wind_of_project_subfoundation_type_minor: Optional[Union[list[str], Series[str], str]]
            Specific substation foundation design used in the offshore wind project, such as Monopile, Jacket, Suction Bucket, or Semi-submersible.
        wind_of_project_subfoundation_supplier: Optional[Union[list[str], Series[str], str]]
            Name of the company responsible for supplying the substation foundation structure for the offshore wind project. This entity typically fabricates or delivers the structural base on which the offshore substation topside is installed.
        wind_of_project_subfoundation_installer: Optional[Union[list[str], Series[str], str]]
            Name of the company responsible for installing the substation foundation at the offshore wind project site. This entity typically handles marine operations such as transport, lifting, and placement of the foundation structure.
        wind_of_project_subtopside_quantity_units: Optional[Union[list[str], Series[str], str]]
            Number of offshore substation topside units deployed or planned in the offshore wind project. Represents individual topside modules installed on substation foundations.
        wind_of_project_subtopside_mass_ton: Optional[Union[list[str], Series[str], str]]
            Mass (in metric tons) of a single offshore substation topside. Includes structural steel, transformers, switchgear, and auxiliary systems.
        wind_of_project_subtopside_voltage_kv: Optional[Union[list[str], Series[str], str]]
            Nominal voltage level (in kilovolts) handled by the offshore substation topside. Used to classify transmission design and electrical capacity.
        wind_of_project_subtopside_supplier: Optional[Union[list[str], Series[str], str]]
            Name of the company responsible for supplying the substation topside for the offshore wind project. This includes manufacturing or assembling the electrical equipment platform that sits atop the foundation.
        wind_of_project_subtopside_installer: Optional[Union[list[str], Series[str], str]]
            Name of the company responsible for installing the substation topside for the offshore wind project. This includes offshore lifting, placement, and integration of the topside with the foundation.
        wind_of_project_transmission_scope: Optional[Union[list[str], Series[str], str]]
            Classification of transmission responsibility for the offshore wind project. Indicates whether the grid connection and transmission infrastructure are managed by the project developer or delegated to a transmission system operator (TSO).
        wind_of_project_transmission_system_name: Optional[Union[list[str], Series[str], str]]
            Name or designation of the transmission system associated with the offshore wind project. May refer to an offshore grid system, cable corridor, or transmission scheme.
        wind_of_project_transmission_converter_name: Optional[Union[list[str], Series[str], str]]
            Name or identifier of the offshore or onshore converter station linked to the project’s transmission system. Relevant for high-voltage direct current (HVDC) and complex grid connection setups.
        wind_of_project_transmission_owner: Optional[Union[list[str], Series[str], str]]
            Name of the company or organization that owns the transmission infrastructure (e.g., export cables, substations, converter stations) linked to the offshore wind project. May include TSOs, utilities, or dedicated transmission asset owners.
        wind_of_project_transmission_operator: Optional[Union[list[str], Series[str], str]]
            Name of the company or organization responsible for operating and maintaining the offshore transmission system (e.g., cables, substations). May be the same as the owner or a separate third-party operator depending on market structure.
        created_time: Optional[date]
            Timestamp indicating when the factory record was first created in the system. Important for version tracking, internal audits, and source accountability.
        created_time_lt: Optional[date]
            Filter records where created time is less than the supplied date.
        created_time_lte: Optional[date]
            Filter records where created time is less than or equal to the supplied date.
        created_time_gt: Optional[date]
            Filter records where created time is greater than the supplied date.
        created_time_gte: Optional[date]
            Filter records where created time is greater than or equal to the supplied date.
        modified_time: Optional[date]
            Timestamp of the most recent update made to the factory record. Ensures traceability of changes.
        modified_time_lt: Optional[date]
            Filter records where modified time is less than the supplied date.
        modified_time_lte: Optional[date]
            Filter records where modified time is less than or equal to the supplied date.
        modified_time_gt: Optional[date]
            Filter records where modified time is greater than the supplied date.
        modified_time_gte: Optional[date]
            Filter records where modified time is greater than or equal to the supplied date.
        filter_exp: Optional[str]
            Optional filter expression appended to filters generated from the other arguments.
        page: int
            Page number to retrieve.
        page_size: int
            Maximum number of records to retrieve per page.
        raw: bool
            When True, return the raw requests Response instead of a DataFrame.
        paginate: bool
            When True, retrieve all available pages.

        Returns
        -------
        DataFrame or Response
            A normalized pandas DataFrame, or the raw response when ``raw=True``."""
        filter_params: list[str] = []
        filter_params.append(list_to_filter("projectName", project_name))
        filter_params.append(list_to_filter("projectNameNative", project_name_native))
        filter_params.append(list_to_filter("projectPhase", project_phase))
        filter_params.append(list_to_filter("projectNameFull", project_name_full))
        filter_params.append(list_to_filter("recordID", record_id))
        filter_params.append(list_to_filter("technology", technology))
        filter_params.append(list_to_filter("technologyMajor", technology_major))
        filter_params.append(
            list_to_filter("technologiesPresent", technologies_present)
        )
        filter_params.append(list_to_filter("isHybridProject", is_hybrid_project))
        filter_params.append(list_to_filter("tenderName", tender_name))
        filter_params.append(list_to_filter("isTenderedProject", is_tendered_project))
        filter_params.append(list_to_filter("geography", geography))
        filter_params.append(list_to_filter("isoRtoRegion", iso_rto_region))
        filter_params.append(list_to_filter("regionMinor", region_minor))
        filter_params.append(list_to_filter("regionMajor", region_major))
        filter_params.append(list_to_filter("stateProvince", state_province))
        filter_params.append(list_to_filter("cityCounty", city_county))
        filter_params.append(list_to_filter("latitude", latitude))
        filter_params.append(list_to_filter("longitude", longitude))
        filter_params.append(list_to_filter("projectStatus", project_status))
        filter_params.append(list_to_filter("projectStatusMajor", project_status_major))
        filter_params.append(list_to_filter("projectCapacityUOM", project_capacity_uom))
        filter_params.append(list_to_filter("projectCapacityAC", project_capacity_ac))
        filter_params.append(list_to_filter("dateAnnounced", date_announced))
        if date_announced_lt is not None:
            filter_params.append(f'dateAnnounced < "{date_announced_lt}"')
        if date_announced_lte is not None:
            filter_params.append(f'dateAnnounced <= "{date_announced_lte}"')
        if date_announced_gt is not None:
            filter_params.append(f'dateAnnounced > "{date_announced_gt}"')
        if date_announced_gte is not None:
            filter_params.append(f'dateAnnounced >= "{date_announced_gte}"')
        filter_params.append(list_to_filter("yearAnnounced", year_announced))
        filter_params.append(
            list_to_filter("datePermittingCompletion", date_permitting_completion)
        )
        if date_permitting_completion_lt is not None:
            filter_params.append(
                f'datePermittingCompletion < "{date_permitting_completion_lt}"'
            )
        if date_permitting_completion_lte is not None:
            filter_params.append(
                f'datePermittingCompletion <= "{date_permitting_completion_lte}"'
            )
        if date_permitting_completion_gt is not None:
            filter_params.append(
                f'datePermittingCompletion > "{date_permitting_completion_gt}"'
            )
        if date_permitting_completion_gte is not None:
            filter_params.append(
                f'datePermittingCompletion >= "{date_permitting_completion_gte}"'
            )
        filter_params.append(list_to_filter("dateFinanced", date_financed))
        if date_financed_lt is not None:
            filter_params.append(f'dateFinanced < "{date_financed_lt}"')
        if date_financed_lte is not None:
            filter_params.append(f'dateFinanced <= "{date_financed_lte}"')
        if date_financed_gt is not None:
            filter_params.append(f'dateFinanced > "{date_financed_gt}"')
        if date_financed_gte is not None:
            filter_params.append(f'dateFinanced >= "{date_financed_gte}"')
        filter_params.append(list_to_filter("dateConstruction", date_construction))
        if date_construction_lt is not None:
            filter_params.append(f'dateConstruction < "{date_construction_lt}"')
        if date_construction_lte is not None:
            filter_params.append(f'dateConstruction <= "{date_construction_lte}"')
        if date_construction_gt is not None:
            filter_params.append(f'dateConstruction > "{date_construction_gt}"')
        if date_construction_gte is not None:
            filter_params.append(f'dateConstruction >= "{date_construction_gte}"')
        filter_params.append(list_to_filter("dateCompleted", date_completed))
        if date_completed_lt is not None:
            filter_params.append(f'dateCompleted < "{date_completed_lt}"')
        if date_completed_lte is not None:
            filter_params.append(f'dateCompleted <= "{date_completed_lte}"')
        if date_completed_gt is not None:
            filter_params.append(f'dateCompleted > "{date_completed_gt}"')
        if date_completed_gte is not None:
            filter_params.append(f'dateCompleted >= "{date_completed_gte}"')
        filter_params.append(list_to_filter("dateOnline", date_online))
        if date_online_lt is not None:
            filter_params.append(f'dateOnline < "{date_online_lt}"')
        if date_online_lte is not None:
            filter_params.append(f'dateOnline <= "{date_online_lte}"')
        if date_online_gt is not None:
            filter_params.append(f'dateOnline > "{date_online_gt}"')
        if date_online_gte is not None:
            filter_params.append(f'dateOnline >= "{date_online_gte}"')
        filter_params.append(list_to_filter("yearOnline", year_online))
        filter_params.append(list_to_filter("dateOffline", date_offline))
        if date_offline_lt is not None:
            filter_params.append(f'dateOffline < "{date_offline_lt}"')
        if date_offline_lte is not None:
            filter_params.append(f'dateOffline <= "{date_offline_lte}"')
        if date_offline_gt is not None:
            filter_params.append(f'dateOffline > "{date_offline_gt}"')
        if date_offline_gte is not None:
            filter_params.append(f'dateOffline >= "{date_offline_gte}"')
        filter_params.append(list_to_filter("yearOffline", year_offline))
        filter_params.append(list_to_filter("investmentCurrency", investment_currency))
        filter_params.append(list_to_filter("investmentValue", investment_value))
        filter_params.append(list_to_filter("investmentUSDValue", investment_usd_value))
        filter_params.append(
            list_to_filter("capexSupportSchemeName", capex_support_scheme_name)
        )
        filter_params.append(list_to_filter("hasCapexSupport", has_capex_support))
        filter_params.append(list_to_filter("financingCurrency", financing_currency))
        filter_params.append(list_to_filter("financingValue", financing_value))
        filter_params.append(list_to_filter("financingUSDValue", financing_usd_value))
        filter_params.append(list_to_filter("financingProvider", financing_provider))
        filter_params.append(list_to_filter("fundingCurrency", funding_currency))
        filter_params.append(list_to_filter("fundingValue", funding_value))
        filter_params.append(list_to_filter("fundingUSDValue", funding_usd_value))
        filter_params.append(list_to_filter("fundingProvider", funding_provider))
        filter_params.append(
            list_to_filter("projectSPVCompanyName", project_spv_company_name)
        )
        filter_params.append(list_to_filter("developer", developer))
        filter_params.append(list_to_filter("operator", operator))
        filter_params.append(list_to_filter("epcContractor", epc_contractor))
        filter_params.append(list_to_filter("oandMContractor", oand_m_contractor))
        filter_params.append(
            list_to_filter("oandMContractStartDate", oand_m_contract_start_date)
        )
        if oand_m_contract_start_date_lt is not None:
            filter_params.append(
                f'oandMContractStartDate < "{oand_m_contract_start_date_lt}"'
            )
        if oand_m_contract_start_date_lte is not None:
            filter_params.append(
                f'oandMContractStartDate <= "{oand_m_contract_start_date_lte}"'
            )
        if oand_m_contract_start_date_gt is not None:
            filter_params.append(
                f'oandMContractStartDate > "{oand_m_contract_start_date_gt}"'
            )
        if oand_m_contract_start_date_gte is not None:
            filter_params.append(
                f'oandMContractStartDate >= "{oand_m_contract_start_date_gte}"'
            )
        filter_params.append(list_to_filter("oandMDurationYear", oand_m_duration_year))
        filter_params.append(
            list_to_filter("oandMContractEndDate", oand_m_contract_end_date)
        )
        if oand_m_contract_end_date_lt is not None:
            filter_params.append(
                f'oandMContractEndDate < "{oand_m_contract_end_date_lt}"'
            )
        if oand_m_contract_end_date_lte is not None:
            filter_params.append(
                f'oandMContractEndDate <= "{oand_m_contract_end_date_lte}"'
            )
        if oand_m_contract_end_date_gt is not None:
            filter_params.append(
                f'oandMContractEndDate > "{oand_m_contract_end_date_gt}"'
            )
        if oand_m_contract_end_date_gte is not None:
            filter_params.append(
                f'oandMContractEndDate >= "{oand_m_contract_end_date_gte}"'
            )
        filter_params.append(list_to_filter("primaryOwner", primary_owner))
        filter_params.append(list_to_filter("primaryOwnerShare", primary_owner_share))
        filter_params.append(list_to_filter("otherOwner", other_owner))
        filter_params.append(list_to_filter("legacyOwner", legacy_owner))
        filter_params.append(list_to_filter("offtakeName", offtake_name))
        filter_params.append(
            list_to_filter("windTurbineSupplier", wind_turbine_supplier)
        )
        filter_params.append(
            list_to_filter("windTurbineConfiguration", wind_turbine_configuration)
        )
        filter_params.append(
            list_to_filter("windTurbinePlatform", wind_turbine_platform)
        )
        filter_params.append(
            list_to_filter("windTurbineQuantityUnits", wind_turbine_quantity_units)
        )
        filter_params.append(
            list_to_filter(
                "windTurbineNominalRatingMegawatt", wind_turbine_nominal_rating_megawatt
            )
        )
        filter_params.append(
            list_to_filter(
                "windTurbineRotorDiameterMeter", wind_turbine_rotor_diameter_meter
            )
        )
        filter_params.append(
            list_to_filter("windTurbineHubHeightMeter", wind_turbine_hub_height_meter)
        )
        filter_params.append(
            list_to_filter(
                "windTurbineSpecificPowerWattsPerSquareMeter",
                wind_turbine_specific_power_watts_per_square_meter,
            )
        )
        filter_params.append(
            list_to_filter(
                "windTurbineNominalRatingSegment", wind_turbine_nominal_rating_segment
            )
        )
        filter_params.append(
            list_to_filter(
                "windTurbineRotorDiameterSegment", wind_turbine_rotor_diameter_segment
            )
        )
        filter_params.append(
            list_to_filter(
                "windTurbineSpecificPowerSegment", wind_turbine_specific_power_segment
            )
        )
        filter_params.append(
            list_to_filter(
                "windOfProjectSitingWaterbody", wind_of_project_siting_waterbody
            )
        )
        filter_params.append(
            list_to_filter("windOfProjectSiteAreaSqKm", wind_of_project_site_area_sq_km)
        )
        filter_params.append(
            list_to_filter(
                "windOfProjectDepthMinMeter", wind_of_project_depth_min_meter
            )
        )
        filter_params.append(
            list_to_filter(
                "windOfProjectWaterDepthMaxMeter", wind_of_project_water_depth_max_meter
            )
        )
        filter_params.append(
            list_to_filter(
                "windOfProjectDistanceToShoreMinMeter",
                wind_of_project_distance_to_shore_min_meter,
            )
        )
        filter_params.append(
            list_to_filter(
                "windOfProjectDistanceToShoreMaxMeter",
                wind_of_project_distance_to_shore_max_meter,
            )
        )
        filter_params.append(
            list_to_filter(
                "windOfProjectInstallationPortValue",
                wind_of_project_installation_port_value,
            )
        )
        filter_params.append(
            list_to_filter(
                "windOfProjectMaintenancePortValue",
                wind_of_project_maintenance_port_value,
            )
        )
        filter_params.append(
            list_to_filter(
                "windOfProjectEquipmentSupplyPortValue",
                wind_of_project_equipment_supply_port_value,
            )
        )
        filter_params.append(
            list_to_filter(
                "windOfProjectFoundationTypeMajor",
                wind_of_project_foundation_type_major,
            )
        )
        filter_params.append(
            list_to_filter(
                "windOfProjectFoundationTypeMinor",
                wind_of_project_foundation_type_minor,
            )
        )
        filter_params.append(
            list_to_filter(
                "windOfProjectFoundationQuantityUnit",
                wind_of_project_foundation_quantity_unit,
            )
        )
        filter_params.append(
            list_to_filter(
                "windOfProjectFoundationMassTon", wind_of_project_foundation_mass_ton
            )
        )
        filter_params.append(
            list_to_filter(
                "windOfProjectFoundationLengthMeter",
                wind_of_project_foundation_length_meter,
            )
        )
        filter_params.append(
            list_to_filter(
                "windOfProjectFoundationDiameterMeter",
                wind_of_project_foundation_diameter_meter,
            )
        )
        filter_params.append(
            list_to_filter(
                "windOfProjectFoundationSupplier", wind_of_project_foundation_supplier
            )
        )
        filter_params.append(
            list_to_filter(
                "windOfProjectFoundationInstaller", wind_of_project_foundation_installer
            )
        )
        filter_params.append(
            list_to_filter(
                "windOfProjectTransitionPieceQuantityUnit",
                wind_of_project_transition_piece_quantity_unit,
            )
        )
        filter_params.append(
            list_to_filter(
                "windOfProjectTransitionPieceMassTon",
                wind_of_project_transition_piece_mass_ton,
            )
        )
        filter_params.append(
            list_to_filter(
                "windOfProjectTransitionPieceLengthMeter",
                wind_of_project_transition_piece_length_meter,
            )
        )
        filter_params.append(
            list_to_filter(
                "windOfProjectTransitionPieceDiameterMeter",
                wind_of_project_transition_piece_diameter_meter,
            )
        )
        filter_params.append(
            list_to_filter(
                "windOfProjectTransitionPieceSupplier",
                wind_of_project_transition_piece_supplier,
            )
        )
        filter_params.append(
            list_to_filter(
                "windOfProjectTransitionPieceInstaller",
                wind_of_project_transition_piece_installer,
            )
        )
        filter_params.append(
            list_to_filter(
                "windOfProjectArrayCableLengthMeter",
                wind_of_project_array_cable_length_meter,
            )
        )
        filter_params.append(
            list_to_filter(
                "windOfProjectArrayCableVoltageKV",
                wind_of_project_array_cable_voltage_kv,
            )
        )
        filter_params.append(
            list_to_filter(
                "windOfProjectArrayCableSupplier", wind_of_project_array_cable_supplier
            )
        )
        filter_params.append(
            list_to_filter(
                "windOfProjectArrayCableInstaller",
                wind_of_project_array_cable_installer,
            )
        )
        filter_params.append(
            list_to_filter(
                "windOfProjectExportCableLengthMeter",
                wind_of_project_export_cable_length_meter,
            )
        )
        filter_params.append(
            list_to_filter(
                "windOfProjectExportCableVoltageKV",
                wind_of_project_export_cable_voltage_kv,
            )
        )
        filter_params.append(
            list_to_filter(
                "windOfProjectExportCableCurrentType",
                wind_of_project_export_cable_current_type,
            )
        )
        filter_params.append(
            list_to_filter(
                "windOfProjectExportCableSupplier",
                wind_of_project_export_cable_supplier,
            )
        )
        filter_params.append(
            list_to_filter(
                "windOfProjectExportCableInstaller",
                wind_of_project_export_cable_installer,
            )
        )
        filter_params.append(
            list_to_filter(
                "windOfProjectSubfoundationQuantityUnit",
                wind_of_project_subfoundation_quantity_unit,
            )
        )
        filter_params.append(
            list_to_filter(
                "windOfProjectSubfoundationMassTon",
                wind_of_project_subfoundation_mass_ton,
            )
        )
        filter_params.append(
            list_to_filter(
                "windOfProjectSubfoundationLengthMeter",
                wind_of_project_subfoundation_length_meter,
            )
        )
        filter_params.append(
            list_to_filter(
                "windOfProjectSubfoundationTypeMajor",
                wind_of_project_subfoundation_type_major,
            )
        )
        filter_params.append(
            list_to_filter(
                "windOfProjectSubfoundationTypeMinor",
                wind_of_project_subfoundation_type_minor,
            )
        )
        filter_params.append(
            list_to_filter(
                "windOfProjectSubfoundationSupplier",
                wind_of_project_subfoundation_supplier,
            )
        )
        filter_params.append(
            list_to_filter(
                "windOfProjectSubfoundationInstaller",
                wind_of_project_subfoundation_installer,
            )
        )
        filter_params.append(
            list_to_filter(
                "windOfProjectSubtopsideQuantityUnits",
                wind_of_project_subtopside_quantity_units,
            )
        )
        filter_params.append(
            list_to_filter(
                "windOfProjectSubtopsideMassTon", wind_of_project_subtopside_mass_ton
            )
        )
        filter_params.append(
            list_to_filter(
                "windOfProjectSubtopsideVoltageKV",
                wind_of_project_subtopside_voltage_kv,
            )
        )
        filter_params.append(
            list_to_filter(
                "windOfProjectSubtopsideSupplier", wind_of_project_subtopside_supplier
            )
        )
        filter_params.append(
            list_to_filter(
                "windOfProjectSubtopsideInstaller", wind_of_project_subtopside_installer
            )
        )
        filter_params.append(
            list_to_filter(
                "windOfProjectTransmissionScope", wind_of_project_transmission_scope
            )
        )
        filter_params.append(
            list_to_filter(
                "windOfProjectTransmissionSystemName",
                wind_of_project_transmission_system_name,
            )
        )
        filter_params.append(
            list_to_filter(
                "windOfProjectTransmissionConverterName",
                wind_of_project_transmission_converter_name,
            )
        )
        filter_params.append(
            list_to_filter(
                "windOfProjectTransmissionOwner", wind_of_project_transmission_owner
            )
        )
        filter_params.append(
            list_to_filter(
                "windOfProjectTransmissionOperator",
                wind_of_project_transmission_operator,
            )
        )
        filter_params.append(list_to_filter("createdTime", created_time))
        if created_time_lt is not None:
            filter_params.append(f'createdTime < "{created_time_lt}"')
        if created_time_lte is not None:
            filter_params.append(f'createdTime <= "{created_time_lte}"')
        if created_time_gt is not None:
            filter_params.append(f'createdTime > "{created_time_gt}"')
        if created_time_gte is not None:
            filter_params.append(f'createdTime >= "{created_time_gte}"')
        filter_params.append(list_to_filter("modifiedTime", modified_time))
        if modified_time_lt is not None:
            filter_params.append(f'modifiedTime < "{modified_time_lt}"')
        if modified_time_lte is not None:
            filter_params.append(f'modifiedTime <= "{modified_time_lte}"')
        if modified_time_gt is not None:
            filter_params.append(f'modifiedTime > "{modified_time_gt}"')
        if modified_time_gte is not None:
            filter_params.append(f'modifiedTime >= "{modified_time_gte}"')
        filter_params = [fp for fp in filter_params if fp != ""]
        if filter_exp is None:
            filter_exp = " AND ".join(filter_params)
        elif filter_params:
            filter_exp = " AND ".join(filter_params) + " AND (" + filter_exp + ")"
        params = {"page": page, "pageSize": page_size, "filter": filter_exp}
        return get_data(
            path="analytics/cet/projects/v1/offshore-wind",
            params=params,
            df_fn=self._convert_to_df,
            raw=raw,
            paginate=paginate,
        )

    def get_energy_storage(
        self,
        *,
        project_name: Optional[Union[list[str], Series[str], str]] = None,
        project_name_native: Optional[Union[list[str], Series[str], str]] = None,
        project_phase: Optional[Union[list[str], Series[str], str]] = None,
        project_name_full: Optional[Union[list[str], Series[str], str]] = None,
        record_id: Optional[Union[list[str], Series[str], str]] = None,
        technology: Optional[Union[list[str], Series[str], str]] = None,
        technology_major: Optional[Union[list[str], Series[str], str]] = None,
        technologies_present: Optional[Union[list[str], Series[str], str]] = None,
        is_hybrid_project: Optional[Union[list[str], Series[str], str]] = None,
        tender_name: Optional[Union[list[str], Series[str], str]] = None,
        is_tendered_project: Optional[Union[list[str], Series[str], str]] = None,
        geography: Optional[Union[list[str], Series[str], str]] = None,
        iso_rto_region: Optional[Union[list[str], Series[str], str]] = None,
        region_minor: Optional[Union[list[str], Series[str], str]] = None,
        region_major: Optional[Union[list[str], Series[str], str]] = None,
        state_province: Optional[Union[list[str], Series[str], str]] = None,
        city_county: Optional[Union[list[str], Series[str], str]] = None,
        latitude: Optional[Union[list[str], Series[str], str]] = None,
        longitude: Optional[Union[list[str], Series[str], str]] = None,
        e_ss_project_technology_minor: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        e_s_project_technology_major: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        e_s_project_storage_technology_detail: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        project_capacity_uom: Optional[Union[list[str], Series[str], str]] = None,
        project_capacity_ac: Optional[Union[list[str], Series[str], str]] = None,
        project_storage_capacity_uom: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        project_storage_capacity: Optional[Union[list[str], Series[str], str]] = None,
        e_s_project_storage_duration_hours: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        e_s_project_storage_duration_category: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        project_status: Optional[Union[list[str], Series[str], str]] = None,
        project_status_major: Optional[Union[list[str], Series[str], str]] = None,
        date_announced: Optional[date] = None,
        date_announced_lt: Optional[date] = None,
        date_announced_lte: Optional[date] = None,
        date_announced_gt: Optional[date] = None,
        date_announced_gte: Optional[date] = None,
        year_announced: Optional[Union[list[str], Series[str], str]] = None,
        date_permitting_completion: Optional[date] = None,
        date_permitting_completion_lt: Optional[date] = None,
        date_permitting_completion_lte: Optional[date] = None,
        date_permitting_completion_gt: Optional[date] = None,
        date_permitting_completion_gte: Optional[date] = None,
        date_financed: Optional[date] = None,
        date_financed_lt: Optional[date] = None,
        date_financed_lte: Optional[date] = None,
        date_financed_gt: Optional[date] = None,
        date_financed_gte: Optional[date] = None,
        date_construction: Optional[date] = None,
        date_construction_lt: Optional[date] = None,
        date_construction_lte: Optional[date] = None,
        date_construction_gt: Optional[date] = None,
        date_construction_gte: Optional[date] = None,
        date_completed: Optional[date] = None,
        date_completed_lt: Optional[date] = None,
        date_completed_lte: Optional[date] = None,
        date_completed_gt: Optional[date] = None,
        date_completed_gte: Optional[date] = None,
        date_online: Optional[date] = None,
        date_online_lt: Optional[date] = None,
        date_online_lte: Optional[date] = None,
        date_online_gt: Optional[date] = None,
        date_online_gte: Optional[date] = None,
        year_online: Optional[Union[list[str], Series[str], str]] = None,
        date_offline: Optional[date] = None,
        date_offline_lt: Optional[date] = None,
        date_offline_lte: Optional[date] = None,
        date_offline_gt: Optional[date] = None,
        date_offline_gte: Optional[date] = None,
        year_offline: Optional[Union[list[str], Series[str], str]] = None,
        e_s_project_microgrid: Optional[Union[list[str], Series[str], str]] = None,
        e_s_project_second_life: Optional[Union[list[str], Series[str], str]] = None,
        e_s_project_ev_charging_present: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        e_s_project_vpp: Optional[Union[list[str], Series[str], str]] = None,
        e_s_project_acdc_coupling: Optional[Union[list[str], Series[str], str]] = None,
        e_s_project_interconnection: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        project_siting: Optional[Union[list[str], Series[str], str]] = None,
        e_s_project_siting_detail: Optional[Union[list[str], Series[str], str]] = None,
        project_siting_major: Optional[Union[list[str], Series[str], str]] = None,
        e_ss_project_primary_storage_application: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        e_s_project_primary_storage_application_major: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        e_s_project_other_storage_application: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        project_spv_company_name: Optional[Union[list[str], Series[str], str]] = None,
        investment_currency: Optional[Union[list[str], Series[str], str]] = None,
        investment_value: Optional[Union[list[str], Series[str], str]] = None,
        investment_usd_value: Optional[Union[list[str], Series[str], str]] = None,
        capex_support_scheme_name: Optional[Union[list[str], Series[str], str]] = None,
        has_capex_support: Optional[Union[list[str], Series[str], str]] = None,
        financing_currency: Optional[Union[list[str], Series[str], str]] = None,
        financing_value: Optional[Union[list[str], Series[str], str]] = None,
        financing_usd_value: Optional[Union[list[str], Series[str], str]] = None,
        financing_provider: Optional[Union[list[str], Series[str], str]] = None,
        funding_currency: Optional[Union[list[str], Series[str], str]] = None,
        funding_value: Optional[Union[list[str], Series[str], str]] = None,
        funding_usd_value: Optional[Union[list[str], Series[str], str]] = None,
        funding_provider: Optional[Union[list[str], Series[str], str]] = None,
        developer: Optional[Union[list[str], Series[str], str]] = None,
        operator: Optional[Union[list[str], Series[str], str]] = None,
        epc_contractor: Optional[Union[list[str], Series[str], str]] = None,
        oand_m_contractor: Optional[Union[list[str], Series[str], str]] = None,
        oand_m_contract_start_date: Optional[date] = None,
        oand_m_contract_start_date_lt: Optional[date] = None,
        oand_m_contract_start_date_lte: Optional[date] = None,
        oand_m_contract_start_date_gt: Optional[date] = None,
        oand_m_contract_start_date_gte: Optional[date] = None,
        oand_m_duration_year: Optional[Union[list[str], Series[str], str]] = None,
        oand_m_contract_end_date: Optional[date] = None,
        oand_m_contract_end_date_lt: Optional[date] = None,
        oand_m_contract_end_date_lte: Optional[date] = None,
        oand_m_contract_end_date_gt: Optional[date] = None,
        oand_m_contract_end_date_gte: Optional[date] = None,
        primary_owner: Optional[Union[list[str], Series[str], str]] = None,
        primary_owner_share: Optional[Union[list[str], Series[str], str]] = None,
        other_owner: Optional[Union[list[str], Series[str], str]] = None,
        legacy_owner: Optional[Union[list[str], Series[str], str]] = None,
        offtake_name: Optional[Union[list[str], Series[str], str]] = None,
        e_ss_project_pcs_supplier: Optional[Union[list[str], Series[str], str]] = None,
        e_ss_battery_cell_supplier: Optional[Union[list[str], Series[str], str]] = None,
        e_ss_project_dc_system_supplier: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        e_ss_project_ac_system_integrator: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        e_s_project_storage_product_name: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        e_ss_project_software_supplier: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        created_time: Optional[date] = None,
        created_time_lt: Optional[date] = None,
        created_time_lte: Optional[date] = None,
        created_time_gt: Optional[date] = None,
        created_time_gte: Optional[date] = None,
        modified_time: Optional[date] = None,
        modified_time_lt: Optional[date] = None,
        modified_time_lte: Optional[date] = None,
        modified_time_gt: Optional[date] = None,
        modified_time_gte: Optional[date] = None,
        filter_exp: Optional[str] = None,
        page: int = 1,
        page_size: int = 5000,
        raw: bool = False,
        paginate: bool = False,
    ) -> Union[DataFrame, Response]:
        """Get data from the energy-storage dataset (Energy Storage Projects).

        Table of key data points relating to energy storage plants, including information on location, capacity, stakeholders, technology, status and more.

        Parameters
        ----------
        project_name: Optional[Union[list[str], Series[str], str]]
            Official or publicly known name of the project. Used for project-level tracking and correlation with asset databases.
        project_name_native: Optional[Union[list[str], Series[str], str]]
            Native or local-language version of the project name, if applicable. Supports regional context and enhances recognition in non-English-speaking markets.
        project_phase: Optional[Union[list[str], Series[str], str]]
            Indicates the specific stage or phase of the project’s development, such as Phase 1, Phase 2, Pilot, or Expansion. For instance it helps differentiate between multiple phases within a single wind farm or cluster.
        project_name_full: Optional[Union[list[str], Series[str], str]]
            Extended full name of the project created by amalgamating the project name with the project phase.
        record_id: Optional[Union[list[str], Series[str], str]]
            A unique alphanumeric identifier assigned to each record using internal naming conventions. The format ensures consistency, deduplication, and cross-system integration. Each ID includes a team/source prefix (e.g., CET), a technology tag (e.g., ESS, WIND, PV), a concept label indicating asset type (e.g., PROJ for project, FAC for factory), and a sequential numeric code (e.g., CETPROJSMR8, CETESSFAC1194)
        technology: Optional[Union[list[str], Series[str], str]]
            The primary energy generation, storage, transmission, or conversion technology associated with the asset or facility.
        technology_major: Optional[Union[list[str], Series[str], str]]
            The top-level category representing the hierarchical parent of the specific technology. It provides a generalized classification of the asset's function within the energy system (e.g., power generation, energy storage, hydrogen production)
        technologies_present: Optional[Union[list[str], Series[str], str]]
            Field listing all technologies deployed within the hybrid project (e.g., Wind, Solar, Energy Storage, Hydrogen). Enables multi-technology tracking and categorization.
        is_hybrid_project: Optional[Union[list[str], Series[str], str]]
            Binary flag (Yes/No) indicating whether the project integrates multiple technologies (e.g., wind-solar hybrid, wind-storage hybrid). Used to identify hybridization in project architecture.
        tender_name: Optional[Union[list[str], Series[str], str]]
            Name of the tender associated with the project.
        is_tendered_project: Optional[Union[list[str], Series[str], str]]
            Indicator of whether the project has gone through a formal tendering process.
        geography: Optional[Union[list[str], Series[str], str]]
            Official S&P Global Ontology classification for geography and regions
        iso_rto_region: Optional[Union[list[str], Series[str], str]]
            Indicates the Independent System Operator (ISO) or Regional Transmission Organization (RTO) jurisdiction the project falls under. Primarily used for U.S.-based projects to classify grid connectivity zones such as PJM, ERCOT, MISO, CAISO, etc. Enables transmission-level segmentation and regulatory analysis.
        region_minor: Optional[Union[list[str], Series[str], str]]
            Subregional grouping derived from Geography to enable structured aggregation and analysis. Examples: Southeast Asia, Central Europe, East Africa.
        region_major: Optional[Union[list[str], Series[str], str]]
            High-level macro-region associated with the Geography, used for global rollups and strategic segmentation. Examples: Asia Pacific, Europe, Middle East & Africa, Americas.
        state_province: Optional[Union[list[str], Series[str], str]]
            Name of the state, province, or equivalent first-level administrative division associated with the geography.
        city_county: Optional[Union[list[str], Series[str], str]]
            Name of the city, municipality, or county where the entity (e.g., factory, plant, project site) is located.
        latitude: Optional[Union[list[str], Series[str], str]]
            Latitude coordinate of the asset location, stored in decimal format.
        longitude: Optional[Union[list[str], Series[str], str]]
            Longitude coordinate of the factory location, stored in decimal format.
        e_ss_project_technology_minor: Optional[Union[list[str], Series[str], str]]
            Description of the subtechnology used in the project.
        e_s_project_technology_major: Optional[Union[list[str], Series[str], str]]
            Major technology type used in the energy storage project (e.g., lithium-ion, mechanical,flow,thermal or sodium ion).
        e_s_project_storage_technology_detail: Optional[Union[list[str], Series[str], str]]
            Detailed description of the storage technology used in the project.
        project_capacity_uom: Optional[Union[list[str], Series[str], str]]
            Reference to the official S&P Global Ontology unit of measure (e.g., megawatts, metric tons).
        project_capacity_ac: Optional[Union[list[str], Series[str], str]]
            Total installed or planned project capacity measured in megawatts (MW), using the alternating current (AC) rating. This field reflects the grid-facing capacity and is used including in interconnection planning, and capacity market analysis.
        project_storage_capacity_uom: Optional[Union[list[str], Series[str], str]]
            Official S&P Global Ontology classification for unit of measure (UOM)
        project_storage_capacity: Optional[Union[list[str], Series[str], str]]
            Total capacity of the storage system, typically measured in megawatt-hours (MWh) or similar units.
        e_s_project_storage_duration_hours: Optional[Union[list[str], Series[str], str]]
            Duration of storage capability measured in hours for energy storage projects.
        e_s_project_storage_duration_category: Optional[Union[list[str], Series[str], str]]
            Categorization of the storage duration based on the duration of the project
        project_status: Optional[Union[list[str], Series[str], str]]
            Granular lifecycle status of the project based on public disclosures or internal tracking. Values reflect specific development stages such as “Announced,” “Permitted,” “Under Construction,” “Operational,” or “Decommissioned.” Serves as the base for categorization into broader lifecycle groups.
        project_status_major: Optional[Union[list[str], Series[str], str]]
            Standardized parent category that groups granular project statuses into broader lifecycle stages such as “Planned,” “Construction,” “Operating,” or “Retired.” Used for simplified filtering and high-level comparison across technologies and geographies.
        date_announced: Optional[date]
            Full date when the entity (e.g., factory, asset, equipment supply contract, or project) was publicly announced or disclosed by a stakeholder. (DD/MM/YYYY)
        date_announced_lt: Optional[date]
            Filter records where date announced is less than the supplied date.
        date_announced_lte: Optional[date]
            Filter records where date announced is less than or equal to the supplied date.
        date_announced_gt: Optional[date]
            Filter records where date announced is greater than the supplied date.
        date_announced_gte: Optional[date]
            Filter records where date announced is greater than or equal to the supplied date.
        year_announced: Optional[Union[list[str], Series[str], str]]
            Calendar year in which the entity (e.g., factory, asset, equipment supply contract, or project) was publicly announced. (YYYY)
        date_permitting_completion: Optional[date]
            Full date when the project completed all required permitting or regulatory approvals. Indicates regulatory readiness to proceed to financing or construction. (MM/DD/YYYY)
        date_permitting_completion_lt: Optional[date]
            Filter records where date permitting completion is less than the supplied date.
        date_permitting_completion_lte: Optional[date]
            Filter records where date permitting completion is less than or equal to the supplied date.
        date_permitting_completion_gt: Optional[date]
            Filter records where date permitting completion is greater than the supplied date.
        date_permitting_completion_gte: Optional[date]
            Filter records where date permitting completion is greater than or equal to the supplied date.
        date_financed: Optional[date]
            Full date when the project achieved financial close or secured binding financing commitments. Used to mark the start of execution phase. (MM/DD/YYYY)
        date_financed_lt: Optional[date]
            Filter records where date financed is less than the supplied date.
        date_financed_lte: Optional[date]
            Filter records where date financed is less than or equal to the supplied date.
        date_financed_gt: Optional[date]
            Filter records where date financed is greater than the supplied date.
        date_financed_gte: Optional[date]
            Filter records where date financed is greater than or equal to the supplied date.
        date_construction: Optional[date]
            Full date when construction or physical build-out of the entity (e.g., factory, asset, project) commenced. Typically marks the start of civil works or infrastructure installation. (DD/MM/YYYY)
        date_construction_lt: Optional[date]
            Filter records where date construction is less than the supplied date.
        date_construction_lte: Optional[date]
            Filter records where date construction is less than or equal to the supplied date.
        date_construction_gt: Optional[date]
            Filter records where date construction is greater than the supplied date.
        date_construction_gte: Optional[date]
            Filter records where date construction is greater than or equal to the supplied date.
        date_completed: Optional[date]
            Full date when major construction activities for the project were completed. May precede grid interconnection or commissioning. (MM/DD/YYYY)
        date_completed_lt: Optional[date]
            Filter records where date completed is less than the supplied date.
        date_completed_lte: Optional[date]
            Filter records where date completed is less than or equal to the supplied date.
        date_completed_gt: Optional[date]
            Filter records where date completed is greater than the supplied date.
        date_completed_gte: Optional[date]
            Filter records where date completed is greater than or equal to the supplied date.
        date_online: Optional[date]
            Full date when the project was commissioned and began generating power or delivering product or equipment. Used to confirm the start date for commercial operations.
        date_online_lt: Optional[date]
            Filter records where date online is less than the supplied date.
        date_online_lte: Optional[date]
            Filter records where date online is less than or equal to the supplied date.
        date_online_gt: Optional[date]
            Filter records where date online is greater than the supplied date.
        date_online_gte: Optional[date]
            Filter records where date online is greater than or equal to the supplied date.
        year_online: Optional[Union[list[str], Series[str], str]]
            Calendar year in which the entity (e.g., factory, asset, project) became operational or entered into service. (YYYY)
        date_offline: Optional[date]
            Full date when the entity (e.g., factory, asset, project) ceased operations, was decommissioned, or formally retired. (DD/MM/YYYY)
        date_offline_lt: Optional[date]
            Filter records where date offline is less than the supplied date.
        date_offline_lte: Optional[date]
            Filter records where date offline is less than or equal to the supplied date.
        date_offline_gt: Optional[date]
            Filter records where date offline is greater than the supplied date.
        date_offline_gte: Optional[date]
            Filter records where date offline is greater than or equal to the supplied date.
        year_offline: Optional[Union[list[str], Series[str], str]]
            Calendar year in which the entity (e.g., factory, asset, project) ceased operations, was decommissioned, or formally retired. (YYYY)
        e_s_project_microgrid: Optional[Union[list[str], Series[str], str]]
            Yes/No flag indicating whether the energy storage project is part of a microgrid. Helps distinguish standalone grid-tied systems from those serving localized, often isolated, power networks.
        e_s_project_second_life: Optional[Union[list[str], Series[str], str]]
            Yes/No flag indicating whether the energy storage project uses second-life battery cells repurposed from prior applications (e.g., electric vehicles). This field identifies systems designed for battery circularity, reuse, and cost-efficient deployments using previously cycled battery modules.
        e_s_project_ev_charging_present: Optional[Union[list[str], Series[str], str]]
            Yes/No flag indicating whether the energy storage system is colocated with or directly integrated into an electric vehicle (EV) charging station. Captures hybrid deployment models where storage supports grid balancing, fast charging, or demand response for EV infrastructure.
        e_s_project_vpp: Optional[Union[list[str], Series[str], str]]
            Yes/No flag indicating whether the energy storage system is enrolled in a Virtual Power Plant (VPP) network. VPP participation enables aggregation of distributed storage systems for grid services such as frequency regulation, demand response, or energy trading.
        e_s_project_acdc_coupling: Optional[Union[list[str], Series[str], str]]
            Identifies the coupling architecture of the energy storage project. Typical values include “AC-Coupled” and “DC-Coupled.” This distinction defines how the storage system interfaces with solar PV or grid infrastructure.
        e_s_project_interconnection: Optional[Union[list[str], Series[str], str]]
            Classification of the grid infrastructure to which the energy storage system is connected. Common values include “Transmission” or “Distribution.”
        project_siting: Optional[Union[list[str], Series[str], str]]
            General information about the project's site, including specific characteristics such as being colocated with renewables or standalone.
        e_s_project_siting_detail: Optional[Union[list[str], Series[str], str]]
            Detailed information about the project's site, indicating which industry it is for
        project_siting_major: Optional[Union[list[str], Series[str], str]]
            Major siting category indicating whether the project is behind the meter, front of the meter, or off-grid.
        e_ss_project_primary_storage_application: Optional[Union[list[str], Series[str], str]]
            Main application or use case for the energy storage system
        e_s_project_primary_storage_application_major: Optional[Union[list[str], Series[str], str]]
            Major category for the primary storage application (e.g., T&D enhancement, renewable enhancement).
        e_s_project_other_storage_application: Optional[Union[list[str], Series[str], str]]
            Additional applications for the energy storage system beyond the primary application
        project_spv_company_name: Optional[Union[list[str], Series[str], str]]
            Name of the Special Purpose Vehicle (SPV) company established specifically for the development, ownership, or operation of the project. SPVs are commonly used for isolating project risks and facilitating financing structures.
        investment_currency: Optional[Union[list[str], Series[str], str]]
            Reference to the official currency associated with the total investment value.
        investment_value: Optional[Union[list[str], Series[str], str]]
            Total investment value associated with the entity, expressed in the designated investment currency. Represents capital expenditure for establishment, procurement, or expansion activities.
        investment_usd_value: Optional[Union[list[str], Series[str], str]]
            Total investment value associated with the entity, expressed in the designated investment currency. Represents capital expenditure for establishment, procurement, or expansion activities.
        capex_support_scheme_name: Optional[Union[list[str], Series[str], str]]
            Name of the capital expenditure (CapEx) support scheme under which the project is funded or incentivized.
        has_capex_support: Optional[Union[list[str], Series[str], str]]
            Binary flag (Yes/No) indicating whether the project receives any capital expenditure (CAPEX) support
        financing_currency: Optional[Union[list[str], Series[str], str]]
            Reference to the official currency associated with the total investment value.
        financing_value: Optional[Union[list[str], Series[str], str]]
            Total financing value associated with the entity, expressed in the designated financing currency. Represents debt-based or repayable capital secured for construction, development, or procurement activities.
        financing_usd_value: Optional[Union[list[str], Series[str], str]]
            Total financing value associated with the entity, expressed in the designated financing currency. Represents debt-based or repayable capital secured for construction, development, or procurement activities.
        financing_provider: Optional[Union[list[str], Series[str], str]]
            Name of the company or financial institution providing financing for the entity (e.g., factory, port, or project). Represents a source of repayable capital such as loans, credit facilities, or structured finance instruments.
        funding_currency: Optional[Union[list[str], Series[str], str]]
            Reference to the official currency associated with the total funding value.
        funding_value: Optional[Union[list[str], Series[str], str]]
            Total funding value associated with the entity, expressed in the designated funding currency. Represents non-repayable capital received through grants, subsidies, or public programs that do not require financial return.
        funding_usd_value: Optional[Union[list[str], Series[str], str]]
            Total funding value associated with the entity, expressed in the designated funding currency. Represents non-repayable capital received through grants, subsidies, or public programs that do not require financial return.
        funding_provider: Optional[Union[list[str], Series[str], str]]
            Name of the organization or agency providing funding for the entity (e.g., factory, port, or project). Represents a source of non-repayable capital such as grants, subsidies, or public incentive programs.
        developer: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies responsible for developing the entity (e.g., project, factory, or asset). This field captures the entity that led or coordinated the development process.
        operator: Optional[Union[list[str], Series[str], str]]
            Name of the company responsible for operating the entity (e.g., factory, project, port). This entity oversees day-to-day management, execution, and operational activities.
        epc_contractor: Optional[Union[list[str], Series[str], str]]
            Name of the Engineering, Procurement, and Construction (EPC) contractor responsible for executing the project. This entity oversees turnkey delivery of the infrastructure.
        oand_m_contractor: Optional[Union[list[str], Series[str], str]]
            Name of the company responsible for operations and maintenance (O&M) of the project. This entity manages day-to-day functioning, repairs, and ongoing performance.
        oand_m_contract_start_date: Optional[date]
            Full date when the operations and maintenance contract is scheduled to begin or was initiated. Used to establish the operational responsibility timeline. (MM/DD/YYYY)
        oand_m_contract_start_date_lt: Optional[date]
            Filter records where oand m contract start date is less than the supplied date.
        oand_m_contract_start_date_lte: Optional[date]
            Filter records where oand m contract start date is less than or equal to the supplied date.
        oand_m_contract_start_date_gt: Optional[date]
            Filter records where oand m contract start date is greater than the supplied date.
        oand_m_contract_start_date_gte: Optional[date]
            Filter records where oand m contract start date is greater than or equal to the supplied date.
        oand_m_duration_year: Optional[Union[list[str], Series[str], str]]
            Duration (in years) of the operations and maintenance (O&M) contract.
        oand_m_contract_end_date: Optional[date]
            Full date when the operations and maintenance (O&M) contract is scheduled to end. Calculated by adding the duration in years to the contract start date. (MM/DD/YYYY)
        oand_m_contract_end_date_lt: Optional[date]
            Filter records where oand m contract end date is less than the supplied date.
        oand_m_contract_end_date_lte: Optional[date]
            Filter records where oand m contract end date is less than or equal to the supplied date.
        oand_m_contract_end_date_gt: Optional[date]
            Filter records where oand m contract end date is greater than the supplied date.
        oand_m_contract_end_date_gte: Optional[date]
            Filter records where oand m contract end date is greater than or equal to the supplied date.
        primary_owner: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies designated as the primary owner of the entity (e.g., factory, port, or project). This entity is allocated a share of the associated capacity and typically plays a lead role in development, operation, or strategic control.
        primary_owner_share: Optional[Union[list[str], Series[str], str]]
            Comma-separated numeric values indicating the ownership share (%) allocated to each primary owner of the entity (e.g., factory, port, or project). The order of values must match the order of primary owners listed. Field may be left blank if ownership is equally distributed or unknown.
        other_owner: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies identified as secondary owners or stakeholders in the entity (e.g., factory, port, or project). These entities do not receive any allocation of the associated capacity but may participate in development, financing, or shared control.
        legacy_owner: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies previously designated as owner(s) of the entity (e.g., factory, port, or project). Used to capture historical ownership information no longer active in the current period.
        offtake_name: Optional[Union[list[str], Series[str], str]]
            Name assigned to the offtake contract. Includes distinguishing details to uniquely identify the contract
        e_ss_project_pcs_supplier: Optional[Union[list[str], Series[str], str]]
            Name of the company supplying the power conversion system (PCS) equipment for the energy storage project. Represents the main technology provider for PCS components.
        e_ss_battery_cell_supplier: Optional[Union[list[str], Series[str], str]]
            Name of the company supplying battery cells for the energy storage project. Represents the main technology provider for electrochemical cell components used in the system.
        e_ss_project_dc_system_supplier: Optional[Union[list[str], Series[str], str]]
            Name of the company supplying the DC system for the energy storage project. This includes components such as battery racks, DC switchgear, and cabling used within the direct current portion of the system without the PCS
        e_ss_project_ac_system_integrator: Optional[Union[list[str], Series[str], str]]
            Name of the company responsible for integrating the AC-side components of the energy storage system. This may include inverters, transformers, protection relays, and grid connection hardware.
        e_s_project_storage_product_name: Optional[Union[list[str], Series[str], str]]
            Commercial product name of the energy storage solution deployed in the project, if available (e.g., Tesla Powerwall, Fluence Cube). Useful for branding-level tracking and analysis of product adoption across markets.
        e_ss_project_software_supplier: Optional[Union[list[str], Series[str], str]]
            Name of the company responsible for supplying the software used in the energy storage project. This may include energy management systems (EMS), battery management systems (BMS), SCADA, or optimization algorithms.
        created_time: Optional[date]
            Timestamp indicating when the factory record was first created in the system. Important for version tracking, internal audits, and source accountability.
        created_time_lt: Optional[date]
            Filter records where created time is less than the supplied date.
        created_time_lte: Optional[date]
            Filter records where created time is less than or equal to the supplied date.
        created_time_gt: Optional[date]
            Filter records where created time is greater than the supplied date.
        created_time_gte: Optional[date]
            Filter records where created time is greater than or equal to the supplied date.
        modified_time: Optional[date]
            Timestamp of the most recent update made to the factory record. Ensures traceability of changes.
        modified_time_lt: Optional[date]
            Filter records where modified time is less than the supplied date.
        modified_time_lte: Optional[date]
            Filter records where modified time is less than or equal to the supplied date.
        modified_time_gt: Optional[date]
            Filter records where modified time is greater than the supplied date.
        modified_time_gte: Optional[date]
            Filter records where modified time is greater than or equal to the supplied date.
        filter_exp: Optional[str]
            Optional filter expression appended to filters generated from the other arguments.
        page: int
            Page number to retrieve.
        page_size: int
            Maximum number of records to retrieve per page.
        raw: bool
            When True, return the raw requests Response instead of a DataFrame.
        paginate: bool
            When True, retrieve all available pages.

        Returns
        -------
        DataFrame or Response
            A normalized pandas DataFrame, or the raw response when ``raw=True``."""
        filter_params: list[str] = []
        filter_params.append(list_to_filter("projectName", project_name))
        filter_params.append(list_to_filter("projectNameNative", project_name_native))
        filter_params.append(list_to_filter("projectPhase", project_phase))
        filter_params.append(list_to_filter("projectNameFull", project_name_full))
        filter_params.append(list_to_filter("recordID", record_id))
        filter_params.append(list_to_filter("technology", technology))
        filter_params.append(list_to_filter("technologyMajor", technology_major))
        filter_params.append(
            list_to_filter("technologiesPresent", technologies_present)
        )
        filter_params.append(list_to_filter("isHybridProject", is_hybrid_project))
        filter_params.append(list_to_filter("tenderName", tender_name))
        filter_params.append(list_to_filter("isTenderedProject", is_tendered_project))
        filter_params.append(list_to_filter("geography", geography))
        filter_params.append(list_to_filter("isoRtoRegion", iso_rto_region))
        filter_params.append(list_to_filter("regionMinor", region_minor))
        filter_params.append(list_to_filter("regionMajor", region_major))
        filter_params.append(list_to_filter("stateProvince", state_province))
        filter_params.append(list_to_filter("cityCounty", city_county))
        filter_params.append(list_to_filter("latitude", latitude))
        filter_params.append(list_to_filter("longitude", longitude))
        filter_params.append(
            list_to_filter("eSSProjectTechnologyMinor", e_ss_project_technology_minor)
        )
        filter_params.append(
            list_to_filter("eSProjectTechnologyMajor", e_s_project_technology_major)
        )
        filter_params.append(
            list_to_filter(
                "eSProjectStorageTechnologyDetail",
                e_s_project_storage_technology_detail,
            )
        )
        filter_params.append(list_to_filter("projectCapacityUOM", project_capacity_uom))
        filter_params.append(list_to_filter("projectCapacityAC", project_capacity_ac))
        filter_params.append(
            list_to_filter("projectStorageCapacityUOM", project_storage_capacity_uom)
        )
        filter_params.append(
            list_to_filter("projectStorageCapacity", project_storage_capacity)
        )
        filter_params.append(
            list_to_filter(
                "eSProjectStorageDurationHours", e_s_project_storage_duration_hours
            )
        )
        filter_params.append(
            list_to_filter(
                "eSProjectStorageDurationCategory",
                e_s_project_storage_duration_category,
            )
        )
        filter_params.append(list_to_filter("projectStatus", project_status))
        filter_params.append(list_to_filter("projectStatusMajor", project_status_major))
        filter_params.append(list_to_filter("dateAnnounced", date_announced))
        if date_announced_lt is not None:
            filter_params.append(f'dateAnnounced < "{date_announced_lt}"')
        if date_announced_lte is not None:
            filter_params.append(f'dateAnnounced <= "{date_announced_lte}"')
        if date_announced_gt is not None:
            filter_params.append(f'dateAnnounced > "{date_announced_gt}"')
        if date_announced_gte is not None:
            filter_params.append(f'dateAnnounced >= "{date_announced_gte}"')
        filter_params.append(list_to_filter("yearAnnounced", year_announced))
        filter_params.append(
            list_to_filter("datePermittingCompletion", date_permitting_completion)
        )
        if date_permitting_completion_lt is not None:
            filter_params.append(
                f'datePermittingCompletion < "{date_permitting_completion_lt}"'
            )
        if date_permitting_completion_lte is not None:
            filter_params.append(
                f'datePermittingCompletion <= "{date_permitting_completion_lte}"'
            )
        if date_permitting_completion_gt is not None:
            filter_params.append(
                f'datePermittingCompletion > "{date_permitting_completion_gt}"'
            )
        if date_permitting_completion_gte is not None:
            filter_params.append(
                f'datePermittingCompletion >= "{date_permitting_completion_gte}"'
            )
        filter_params.append(list_to_filter("dateFinanced", date_financed))
        if date_financed_lt is not None:
            filter_params.append(f'dateFinanced < "{date_financed_lt}"')
        if date_financed_lte is not None:
            filter_params.append(f'dateFinanced <= "{date_financed_lte}"')
        if date_financed_gt is not None:
            filter_params.append(f'dateFinanced > "{date_financed_gt}"')
        if date_financed_gte is not None:
            filter_params.append(f'dateFinanced >= "{date_financed_gte}"')
        filter_params.append(list_to_filter("dateConstruction", date_construction))
        if date_construction_lt is not None:
            filter_params.append(f'dateConstruction < "{date_construction_lt}"')
        if date_construction_lte is not None:
            filter_params.append(f'dateConstruction <= "{date_construction_lte}"')
        if date_construction_gt is not None:
            filter_params.append(f'dateConstruction > "{date_construction_gt}"')
        if date_construction_gte is not None:
            filter_params.append(f'dateConstruction >= "{date_construction_gte}"')
        filter_params.append(list_to_filter("dateCompleted", date_completed))
        if date_completed_lt is not None:
            filter_params.append(f'dateCompleted < "{date_completed_lt}"')
        if date_completed_lte is not None:
            filter_params.append(f'dateCompleted <= "{date_completed_lte}"')
        if date_completed_gt is not None:
            filter_params.append(f'dateCompleted > "{date_completed_gt}"')
        if date_completed_gte is not None:
            filter_params.append(f'dateCompleted >= "{date_completed_gte}"')
        filter_params.append(list_to_filter("dateOnline", date_online))
        if date_online_lt is not None:
            filter_params.append(f'dateOnline < "{date_online_lt}"')
        if date_online_lte is not None:
            filter_params.append(f'dateOnline <= "{date_online_lte}"')
        if date_online_gt is not None:
            filter_params.append(f'dateOnline > "{date_online_gt}"')
        if date_online_gte is not None:
            filter_params.append(f'dateOnline >= "{date_online_gte}"')
        filter_params.append(list_to_filter("yearOnline", year_online))
        filter_params.append(list_to_filter("dateOffline", date_offline))
        if date_offline_lt is not None:
            filter_params.append(f'dateOffline < "{date_offline_lt}"')
        if date_offline_lte is not None:
            filter_params.append(f'dateOffline <= "{date_offline_lte}"')
        if date_offline_gt is not None:
            filter_params.append(f'dateOffline > "{date_offline_gt}"')
        if date_offline_gte is not None:
            filter_params.append(f'dateOffline >= "{date_offline_gte}"')
        filter_params.append(list_to_filter("yearOffline", year_offline))
        filter_params.append(
            list_to_filter("eSProjectMicrogrid", e_s_project_microgrid)
        )
        filter_params.append(
            list_to_filter("eSProjectSecondLife", e_s_project_second_life)
        )
        filter_params.append(
            list_to_filter(
                "eSProjectEVChargingPresent", e_s_project_ev_charging_present
            )
        )
        filter_params.append(list_to_filter("eSProjectVPP", e_s_project_vpp))
        filter_params.append(
            list_to_filter("eSProjectACDCCoupling", e_s_project_acdc_coupling)
        )
        filter_params.append(
            list_to_filter("eSProjectInterconnection", e_s_project_interconnection)
        )
        filter_params.append(list_to_filter("projectSiting", project_siting))
        filter_params.append(
            list_to_filter("eSProjectSitingDetail", e_s_project_siting_detail)
        )
        filter_params.append(list_to_filter("projectSitingMajor", project_siting_major))
        filter_params.append(
            list_to_filter(
                "eSSProjectPrimaryStorageApplication",
                e_ss_project_primary_storage_application,
            )
        )
        filter_params.append(
            list_to_filter(
                "eSProjectPrimaryStorageApplicationMajor",
                e_s_project_primary_storage_application_major,
            )
        )
        filter_params.append(
            list_to_filter(
                "eSProjectOtherStorageApplication",
                e_s_project_other_storage_application,
            )
        )
        filter_params.append(
            list_to_filter("projectSPVCompanyName", project_spv_company_name)
        )
        filter_params.append(list_to_filter("investmentCurrency", investment_currency))
        filter_params.append(list_to_filter("investmentValue", investment_value))
        filter_params.append(list_to_filter("investmentUSDValue", investment_usd_value))
        filter_params.append(
            list_to_filter("capexSupportSchemeName", capex_support_scheme_name)
        )
        filter_params.append(list_to_filter("hasCapexSupport", has_capex_support))
        filter_params.append(list_to_filter("financingCurrency", financing_currency))
        filter_params.append(list_to_filter("financingValue", financing_value))
        filter_params.append(list_to_filter("financingUSDValue", financing_usd_value))
        filter_params.append(list_to_filter("financingProvider", financing_provider))
        filter_params.append(list_to_filter("fundingCurrency", funding_currency))
        filter_params.append(list_to_filter("fundingValue", funding_value))
        filter_params.append(list_to_filter("fundingUSDValue", funding_usd_value))
        filter_params.append(list_to_filter("fundingProvider", funding_provider))
        filter_params.append(list_to_filter("developer", developer))
        filter_params.append(list_to_filter("operator", operator))
        filter_params.append(list_to_filter("epcContractor", epc_contractor))
        filter_params.append(list_to_filter("oandMContractor", oand_m_contractor))
        filter_params.append(
            list_to_filter("oandMContractStartDate", oand_m_contract_start_date)
        )
        if oand_m_contract_start_date_lt is not None:
            filter_params.append(
                f'oandMContractStartDate < "{oand_m_contract_start_date_lt}"'
            )
        if oand_m_contract_start_date_lte is not None:
            filter_params.append(
                f'oandMContractStartDate <= "{oand_m_contract_start_date_lte}"'
            )
        if oand_m_contract_start_date_gt is not None:
            filter_params.append(
                f'oandMContractStartDate > "{oand_m_contract_start_date_gt}"'
            )
        if oand_m_contract_start_date_gte is not None:
            filter_params.append(
                f'oandMContractStartDate >= "{oand_m_contract_start_date_gte}"'
            )
        filter_params.append(list_to_filter("oandMDurationYear", oand_m_duration_year))
        filter_params.append(
            list_to_filter("oandMContractEndDate", oand_m_contract_end_date)
        )
        if oand_m_contract_end_date_lt is not None:
            filter_params.append(
                f'oandMContractEndDate < "{oand_m_contract_end_date_lt}"'
            )
        if oand_m_contract_end_date_lte is not None:
            filter_params.append(
                f'oandMContractEndDate <= "{oand_m_contract_end_date_lte}"'
            )
        if oand_m_contract_end_date_gt is not None:
            filter_params.append(
                f'oandMContractEndDate > "{oand_m_contract_end_date_gt}"'
            )
        if oand_m_contract_end_date_gte is not None:
            filter_params.append(
                f'oandMContractEndDate >= "{oand_m_contract_end_date_gte}"'
            )
        filter_params.append(list_to_filter("primaryOwner", primary_owner))
        filter_params.append(list_to_filter("primaryOwnerShare", primary_owner_share))
        filter_params.append(list_to_filter("otherOwner", other_owner))
        filter_params.append(list_to_filter("legacyOwner", legacy_owner))
        filter_params.append(list_to_filter("offtakeName", offtake_name))
        filter_params.append(
            list_to_filter("eSSProjectPCSSupplier", e_ss_project_pcs_supplier)
        )
        filter_params.append(
            list_to_filter("eSSBatteryCellSupplier", e_ss_battery_cell_supplier)
        )
        filter_params.append(
            list_to_filter(
                "eSSProjectDCSystemSupplier", e_ss_project_dc_system_supplier
            )
        )
        filter_params.append(
            list_to_filter(
                "eSSProjectACSystemIntegrator", e_ss_project_ac_system_integrator
            )
        )
        filter_params.append(
            list_to_filter(
                "eSProjectStorageProductName", e_s_project_storage_product_name
            )
        )
        filter_params.append(
            list_to_filter("eSSProjectSoftwareSupplier", e_ss_project_software_supplier)
        )
        filter_params.append(list_to_filter("createdTime", created_time))
        if created_time_lt is not None:
            filter_params.append(f'createdTime < "{created_time_lt}"')
        if created_time_lte is not None:
            filter_params.append(f'createdTime <= "{created_time_lte}"')
        if created_time_gt is not None:
            filter_params.append(f'createdTime > "{created_time_gt}"')
        if created_time_gte is not None:
            filter_params.append(f'createdTime >= "{created_time_gte}"')
        filter_params.append(list_to_filter("modifiedTime", modified_time))
        if modified_time_lt is not None:
            filter_params.append(f'modifiedTime < "{modified_time_lt}"')
        if modified_time_lte is not None:
            filter_params.append(f'modifiedTime <= "{modified_time_lte}"')
        if modified_time_gt is not None:
            filter_params.append(f'modifiedTime > "{modified_time_gt}"')
        if modified_time_gte is not None:
            filter_params.append(f'modifiedTime >= "{modified_time_gte}"')
        filter_params = [fp for fp in filter_params if fp != ""]
        if filter_exp is None:
            filter_exp = " AND ".join(filter_params)
        elif filter_params:
            filter_exp = " AND ".join(filter_params) + " AND (" + filter_exp + ")"
        params = {"page": page, "pageSize": page_size, "filter": filter_exp}
        return get_data(
            path="analytics/cet/projects/v1/energy-storage",
            params=params,
            df_fn=self._convert_to_df,
            raw=raw,
            paginate=paginate,
        )

    def get_pv(
        self,
        *,
        project_name: Optional[Union[list[str], Series[str], str]] = None,
        project_name_native: Optional[Union[list[str], Series[str], str]] = None,
        project_phase: Optional[Union[list[str], Series[str], str]] = None,
        project_name_full: Optional[Union[list[str], Series[str], str]] = None,
        record_id: Optional[Union[list[str], Series[str], str]] = None,
        technology: Optional[Union[list[str], Series[str], str]] = None,
        technology_major: Optional[Union[list[str], Series[str], str]] = None,
        technologies_present: Optional[Union[list[str], Series[str], str]] = None,
        is_hybrid_project: Optional[Union[list[str], Series[str], str]] = None,
        tender_name: Optional[Union[list[str], Series[str], str]] = None,
        is_tendered_project: Optional[Union[list[str], Series[str], str]] = None,
        geography: Optional[Union[list[str], Series[str], str]] = None,
        iso_rto_region: Optional[Union[list[str], Series[str], str]] = None,
        region_minor: Optional[Union[list[str], Series[str], str]] = None,
        region_major: Optional[Union[list[str], Series[str], str]] = None,
        state_province: Optional[Union[list[str], Series[str], str]] = None,
        city_county: Optional[Union[list[str], Series[str], str]] = None,
        latitude: Optional[Union[list[str], Series[str], str]] = None,
        longitude: Optional[Union[list[str], Series[str], str]] = None,
        project_status: Optional[Union[list[str], Series[str], str]] = None,
        project_status_major: Optional[Union[list[str], Series[str], str]] = None,
        project_capacity_uom: Optional[Union[list[str], Series[str], str]] = None,
        project_capacity_ac: Optional[Union[list[str], Series[str], str]] = None,
        project_capacity_dc: Optional[Union[list[str], Series[str], str]] = None,
        p_v_project_dc_to_ac_ratio: Optional[Union[list[str], Series[str], str]] = None,
        p_v_project_microgrid: Optional[Union[list[str], Series[str], str]] = None,
        p_v_project_installation_type: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        p_v_project_installation_type_detail: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        project_siting: Optional[Union[list[str], Series[str], str]] = None,
        project_siting_major: Optional[Union[list[str], Series[str], str]] = None,
        p_v_project_siting_detail: Optional[Union[list[str], Series[str], str]] = None,
        p_v_project_module_type: Optional[Union[list[str], Series[str], str]] = None,
        p_v_project_mounting_type: Optional[Union[list[str], Series[str], str]] = None,
        p_v_project_inverter_type: Optional[Union[list[str], Series[str], str]] = None,
        date_announced: Optional[date] = None,
        date_announced_lt: Optional[date] = None,
        date_announced_lte: Optional[date] = None,
        date_announced_gt: Optional[date] = None,
        date_announced_gte: Optional[date] = None,
        year_announced: Optional[Union[list[str], Series[str], str]] = None,
        date_permitting_completion: Optional[date] = None,
        date_permitting_completion_lt: Optional[date] = None,
        date_permitting_completion_lte: Optional[date] = None,
        date_permitting_completion_gt: Optional[date] = None,
        date_permitting_completion_gte: Optional[date] = None,
        date_financed: Optional[date] = None,
        date_financed_lt: Optional[date] = None,
        date_financed_lte: Optional[date] = None,
        date_financed_gt: Optional[date] = None,
        date_financed_gte: Optional[date] = None,
        date_construction: Optional[date] = None,
        date_construction_lt: Optional[date] = None,
        date_construction_lte: Optional[date] = None,
        date_construction_gt: Optional[date] = None,
        date_construction_gte: Optional[date] = None,
        date_completed: Optional[date] = None,
        date_completed_lt: Optional[date] = None,
        date_completed_lte: Optional[date] = None,
        date_completed_gt: Optional[date] = None,
        date_completed_gte: Optional[date] = None,
        date_online: Optional[date] = None,
        date_online_lt: Optional[date] = None,
        date_online_lte: Optional[date] = None,
        date_online_gt: Optional[date] = None,
        date_online_gte: Optional[date] = None,
        year_online: Optional[Union[list[str], Series[str], str]] = None,
        date_offline: Optional[date] = None,
        date_offline_lt: Optional[date] = None,
        date_offline_lte: Optional[date] = None,
        date_offline_gt: Optional[date] = None,
        date_offline_gte: Optional[date] = None,
        year_offline: Optional[Union[list[str], Series[str], str]] = None,
        investment_currency: Optional[Union[list[str], Series[str], str]] = None,
        investment_value: Optional[Union[list[str], Series[str], str]] = None,
        investment_usd_value: Optional[Union[list[str], Series[str], str]] = None,
        capex_support_scheme_name: Optional[Union[list[str], Series[str], str]] = None,
        has_capex_support: Optional[Union[list[str], Series[str], str]] = None,
        financing_currency: Optional[Union[list[str], Series[str], str]] = None,
        financing_value: Optional[Union[list[str], Series[str], str]] = None,
        financing_usd_value: Optional[Union[list[str], Series[str], str]] = None,
        financing_provider: Optional[Union[list[str], Series[str], str]] = None,
        funding_currency: Optional[Union[list[str], Series[str], str]] = None,
        funding_value: Optional[Union[list[str], Series[str], str]] = None,
        funding_usd_value: Optional[Union[list[str], Series[str], str]] = None,
        funding_provider: Optional[Union[list[str], Series[str], str]] = None,
        project_spv_company_name: Optional[Union[list[str], Series[str], str]] = None,
        developer: Optional[Union[list[str], Series[str], str]] = None,
        operator: Optional[Union[list[str], Series[str], str]] = None,
        epc_contractor: Optional[Union[list[str], Series[str], str]] = None,
        oand_m_contractor: Optional[Union[list[str], Series[str], str]] = None,
        oand_m_contract_start_date: Optional[date] = None,
        oand_m_contract_start_date_lt: Optional[date] = None,
        oand_m_contract_start_date_lte: Optional[date] = None,
        oand_m_contract_start_date_gt: Optional[date] = None,
        oand_m_contract_start_date_gte: Optional[date] = None,
        oand_m_duration_year: Optional[Union[list[str], Series[str], str]] = None,
        oand_m_contract_end_date: Optional[date] = None,
        oand_m_contract_end_date_lt: Optional[date] = None,
        oand_m_contract_end_date_lte: Optional[date] = None,
        oand_m_contract_end_date_gt: Optional[date] = None,
        oand_m_contract_end_date_gte: Optional[date] = None,
        primary_owner: Optional[Union[list[str], Series[str], str]] = None,
        primary_owner_share: Optional[Union[list[str], Series[str], str]] = None,
        other_owner: Optional[Union[list[str], Series[str], str]] = None,
        legacy_owner: Optional[Union[list[str], Series[str], str]] = None,
        offtake_name: Optional[Union[list[str], Series[str], str]] = None,
        p_v_project_inverter_supplier: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        p_v_module_supplier: Optional[Union[list[str], Series[str], str]] = None,
        p_v_project_mount_supplier: Optional[Union[list[str], Series[str], str]] = None,
        created_time: Optional[date] = None,
        created_time_lt: Optional[date] = None,
        created_time_lte: Optional[date] = None,
        created_time_gt: Optional[date] = None,
        created_time_gte: Optional[date] = None,
        modified_time: Optional[date] = None,
        modified_time_lt: Optional[date] = None,
        modified_time_lte: Optional[date] = None,
        modified_time_gt: Optional[date] = None,
        modified_time_gte: Optional[date] = None,
        filter_exp: Optional[str] = None,
        page: int = 1,
        page_size: int = 5000,
        raw: bool = False,
        paginate: bool = False,
    ) -> Union[DataFrame, Response]:
        """Get data from the pv dataset (Solar PV Projects).

        Table of key data points relating to solar PV power plants, including information on location, capacity, stakeholders, technology, status and more.

        Parameters
        ----------
        project_name: Optional[Union[list[str], Series[str], str]]
            Official or publicly known name of the project. Used for project-level tracking and correlation with asset databases.
        project_name_native: Optional[Union[list[str], Series[str], str]]
            Native or local-language version of the project name, if applicable. Supports regional context and enhances recognition in non-English-speaking markets.
        project_phase: Optional[Union[list[str], Series[str], str]]
            Indicates the specific stage or phase of the project’s development, such as Phase 1, Phase 2, Pilot, or Expansion. For instance it helps differentiate between multiple phases within a single wind farm or cluster.
        project_name_full: Optional[Union[list[str], Series[str], str]]
            Extended full name of the project created by amalgamating the project name with the project phase.
        record_id: Optional[Union[list[str], Series[str], str]]
            A unique alphanumeric identifier assigned to each record using internal naming conventions. The format ensures consistency, deduplication, and cross-system integration. Each ID includes a team/source prefix (e.g., CET), a technology tag (e.g., ESS, WIND, PV), a concept label indicating asset type (e.g., PROJ for project, FAC for factory), and a sequential numeric code (e.g., CETPROJSMR8, CETESSFAC1194)
        technology: Optional[Union[list[str], Series[str], str]]
            The primary energy generation, storage, transmission, or conversion technology associated with the asset or facility.
        technology_major: Optional[Union[list[str], Series[str], str]]
            The top-level category representing the hierarchical parent of the specific technology. It provides a generalized classification of the asset's function within the energy system (e.g., power generation, energy storage, hydrogen production)
        technologies_present: Optional[Union[list[str], Series[str], str]]
            Field listing all technologies deployed within the hybrid project (e.g., Wind, Solar, Energy Storage, Hydrogen). Enables multi-technology tracking and categorization.
        is_hybrid_project: Optional[Union[list[str], Series[str], str]]
            Binary flag (Yes/No) indicating whether the project integrates multiple technologies (e.g., wind-solar hybrid, wind-storage hybrid). Used to identify hybridization in project architecture.
        tender_name: Optional[Union[list[str], Series[str], str]]
            Name of the tender associated with the project.
        is_tendered_project: Optional[Union[list[str], Series[str], str]]
            Indicator of whether the project has gone through a formal tendering process.
        geography: Optional[Union[list[str], Series[str], str]]
            Official S&P Global Ontology classification for geography and regions
        iso_rto_region: Optional[Union[list[str], Series[str], str]]
            Indicates the Independent System Operator (ISO) or Regional Transmission Organization (RTO) jurisdiction the project falls under. Primarily used for U.S.-based projects to classify grid connectivity zones such as PJM, ERCOT, MISO, CAISO, etc. Enables transmission-level segmentation and regulatory analysis.
        region_minor: Optional[Union[list[str], Series[str], str]]
            Subregional grouping derived from Geography to enable structured aggregation and analysis. Examples: Southeast Asia, Central Europe, East Africa.
        region_major: Optional[Union[list[str], Series[str], str]]
            High-level macro-region associated with the Geography, used for global rollups and strategic segmentation. Examples: Asia Pacific, Europe, Middle East & Africa, Americas.
        state_province: Optional[Union[list[str], Series[str], str]]
            Name of the state, province, or equivalent first-level administrative division associated with the geography.
        city_county: Optional[Union[list[str], Series[str], str]]
            Name of the city, municipality, or county where the entity (e.g., factory, plant, project site) is located.
        latitude: Optional[Union[list[str], Series[str], str]]
            Latitude coordinate of the asset location, stored in decimal format.
        longitude: Optional[Union[list[str], Series[str], str]]
            Longitude coordinate of the factory location, stored in decimal format.
        project_status: Optional[Union[list[str], Series[str], str]]
            Granular lifecycle status of the project based on public disclosures or internal tracking. Values reflect specific development stages such as “Announced,” “Permitted,” “Under Construction,” “Operational,” or “Decommissioned.” Serves as the base for categorization into broader lifecycle groups.
        project_status_major: Optional[Union[list[str], Series[str], str]]
            Standardized parent category that groups granular project statuses into broader lifecycle stages such as “Planned,” “Construction,” “Operating,” or “Retired.” Used for simplified filtering and high-level comparison across technologies and geographies.
        project_capacity_uom: Optional[Union[list[str], Series[str], str]]
            Reference to the official S&P Global Ontology unit of measure (e.g., megawatts, metric tons).
        project_capacity_ac: Optional[Union[list[str], Series[str], str]]
            Total installed or planned project capacity measured in megawatts (MW), using the alternating current (AC) rating. This field reflects the grid-facing capacity and is used including in interconnection planning, and capacity market analysis.
        project_capacity_dc: Optional[Union[list[str], Series[str], str]]
            Total installed or planned project capacity measured in megawatts (MW), using the direct current (DC) rating as determined by the capacity of solar PV modules installed.
        p_v_project_dc_to_ac_ratio: Optional[Union[list[str], Series[str], str]]
            Specifies the ratio of direct current (DC) capacity to alternating current (AC) capacity for the photovoltaic (PV) project.
        p_v_project_microgrid: Optional[Union[list[str], Series[str], str]]
            Whether the project is a microgrid project
        p_v_project_installation_type: Optional[Union[list[str], Series[str], str]]
            Whether the project is built on the ground, on water (floating) or on buildings (roof mount)
        p_v_project_installation_type_detail: Optional[Union[list[str], Series[str], str]]
            Details on the type of installation
        project_siting: Optional[Union[list[str], Series[str], str]]
            General information about the project's site, including specific characteristics such as being colocated with renewables or standalone.
        project_siting_major: Optional[Union[list[str], Series[str], str]]
            Major siting category indicating whether the project is behind the meter, front of the meter, or off-grid.
        p_v_project_siting_detail: Optional[Union[list[str], Series[str], str]]
            Detailed information about the project's site, indicating which industry it is for
        p_v_project_module_type: Optional[Union[list[str], Series[str], str]]
            The overall type of modules used in the project
        p_v_project_mounting_type: Optional[Union[list[str], Series[str], str]]
            The type of mounting structure used to uphold the modules
        p_v_project_inverter_type: Optional[Union[list[str], Series[str], str]]
            The type of inverters used in the project
        date_announced: Optional[date]
            Full date when the entity (e.g., factory, asset, equipment supply contract, or project) was publicly announced or disclosed by a stakeholder. (DD/MM/YYYY)
        date_announced_lt: Optional[date]
            Filter records where date announced is less than the supplied date.
        date_announced_lte: Optional[date]
            Filter records where date announced is less than or equal to the supplied date.
        date_announced_gt: Optional[date]
            Filter records where date announced is greater than the supplied date.
        date_announced_gte: Optional[date]
            Filter records where date announced is greater than or equal to the supplied date.
        year_announced: Optional[Union[list[str], Series[str], str]]
            Calendar year in which the entity (e.g., factory, asset, equipment supply contract, or project) was publicly announced. (YYYY)
        date_permitting_completion: Optional[date]
            Full date when the project completed all required permitting or regulatory approvals. Indicates regulatory readiness to proceed to financing or construction. (MM/DD/YYYY)
        date_permitting_completion_lt: Optional[date]
            Filter records where date permitting completion is less than the supplied date.
        date_permitting_completion_lte: Optional[date]
            Filter records where date permitting completion is less than or equal to the supplied date.
        date_permitting_completion_gt: Optional[date]
            Filter records where date permitting completion is greater than the supplied date.
        date_permitting_completion_gte: Optional[date]
            Filter records where date permitting completion is greater than or equal to the supplied date.
        date_financed: Optional[date]
            Full date when the project achieved financial close or secured binding financing commitments. Used to mark the start of execution phase. (MM/DD/YYYY)
        date_financed_lt: Optional[date]
            Filter records where date financed is less than the supplied date.
        date_financed_lte: Optional[date]
            Filter records where date financed is less than or equal to the supplied date.
        date_financed_gt: Optional[date]
            Filter records where date financed is greater than the supplied date.
        date_financed_gte: Optional[date]
            Filter records where date financed is greater than or equal to the supplied date.
        date_construction: Optional[date]
            Full date when construction or physical build-out of the entity (e.g., factory, asset, project) commenced. Typically marks the start of civil works or infrastructure installation. (DD/MM/YYYY)
        date_construction_lt: Optional[date]
            Filter records where date construction is less than the supplied date.
        date_construction_lte: Optional[date]
            Filter records where date construction is less than or equal to the supplied date.
        date_construction_gt: Optional[date]
            Filter records where date construction is greater than the supplied date.
        date_construction_gte: Optional[date]
            Filter records where date construction is greater than or equal to the supplied date.
        date_completed: Optional[date]
            Full date when major construction activities for the project were completed. May precede grid interconnection or commissioning. (MM/DD/YYYY)
        date_completed_lt: Optional[date]
            Filter records where date completed is less than the supplied date.
        date_completed_lte: Optional[date]
            Filter records where date completed is less than or equal to the supplied date.
        date_completed_gt: Optional[date]
            Filter records where date completed is greater than the supplied date.
        date_completed_gte: Optional[date]
            Filter records where date completed is greater than or equal to the supplied date.
        date_online: Optional[date]
            Full date when the project was commissioned and began generating power or delivering product or equipment. Used to confirm the start date for commercial operations.
        date_online_lt: Optional[date]
            Filter records where date online is less than the supplied date.
        date_online_lte: Optional[date]
            Filter records where date online is less than or equal to the supplied date.
        date_online_gt: Optional[date]
            Filter records where date online is greater than the supplied date.
        date_online_gte: Optional[date]
            Filter records where date online is greater than or equal to the supplied date.
        year_online: Optional[Union[list[str], Series[str], str]]
            Calendar year in which the entity (e.g., factory, asset, project) became operational or entered into service. (YYYY)
        date_offline: Optional[date]
            Full date when the entity (e.g., factory, asset, project) ceased operations, was decommissioned, or formally retired. (DD/MM/YYYY)
        date_offline_lt: Optional[date]
            Filter records where date offline is less than the supplied date.
        date_offline_lte: Optional[date]
            Filter records where date offline is less than or equal to the supplied date.
        date_offline_gt: Optional[date]
            Filter records where date offline is greater than the supplied date.
        date_offline_gte: Optional[date]
            Filter records where date offline is greater than or equal to the supplied date.
        year_offline: Optional[Union[list[str], Series[str], str]]
            Calendar year in which the entity (e.g., factory, asset, project) ceased operations, was decommissioned, or formally retired. (YYYY)
        investment_currency: Optional[Union[list[str], Series[str], str]]
            Reference to the official currency associated with the total investment value.
        investment_value: Optional[Union[list[str], Series[str], str]]
            Total investment value associated with the entity, expressed in the designated investment currency. Represents capital expenditure for establishment, procurement, or expansion activities.
        investment_usd_value: Optional[Union[list[str], Series[str], str]]
            Total investment value associated with the entity, expressed in the designated investment currency. Represents capital expenditure for establishment, procurement, or expansion activities.
        capex_support_scheme_name: Optional[Union[list[str], Series[str], str]]
            Name of the capital expenditure (CapEx) support scheme under which the project is funded or incentivized.
        has_capex_support: Optional[Union[list[str], Series[str], str]]
            Binary flag (Yes/No) indicating whether the project receives any capital expenditure (CAPEX) support
        financing_currency: Optional[Union[list[str], Series[str], str]]
            Reference to the official currency associated with the total investment value.
        financing_value: Optional[Union[list[str], Series[str], str]]
            Total financing value associated with the entity, expressed in the designated financing currency. Represents debt-based or repayable capital secured for construction, development, or procurement activities.
        financing_usd_value: Optional[Union[list[str], Series[str], str]]
            Total financing value associated with the entity, expressed in the designated financing currency. Represents debt-based or repayable capital secured for construction, development, or procurement activities.
        financing_provider: Optional[Union[list[str], Series[str], str]]
            Name of the company or financial institution providing financing for the entity (e.g., factory, port, or project). Represents a source of repayable capital such as loans, credit facilities, or structured finance instruments.
        funding_currency: Optional[Union[list[str], Series[str], str]]
            Reference to the official currency associated with the total funding value.
        funding_value: Optional[Union[list[str], Series[str], str]]
            Total funding value associated with the entity, expressed in the designated funding currency. Represents non-repayable capital received through grants, subsidies, or public programs that do not require financial return.
        funding_usd_value: Optional[Union[list[str], Series[str], str]]
            Total funding value associated with the entity, expressed in the designated funding currency. Represents non-repayable capital received through grants, subsidies, or public programs that do not require financial return.
        funding_provider: Optional[Union[list[str], Series[str], str]]
            Name of the organization or agency providing funding for the entity (e.g., factory, port, or project). Represents a source of non-repayable capital such as grants, subsidies, or public incentive programs.
        project_spv_company_name: Optional[Union[list[str], Series[str], str]]
            Name of the Special Purpose Vehicle (SPV) company established specifically for the development, ownership, or operation of the project. SPVs are commonly used for isolating project risks and facilitating financing structures.
        developer: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies responsible for developing the entity (e.g., project, factory, or asset). This field captures the entity that led or coordinated the development process.
        operator: Optional[Union[list[str], Series[str], str]]
            Name of the company responsible for operating the entity (e.g., factory, project, port). This entity oversees day-to-day management, execution, and operational activities.
        epc_contractor: Optional[Union[list[str], Series[str], str]]
            Name of the Engineering, Procurement, and Construction (EPC) contractor responsible for executing the project. This entity oversees turnkey delivery of the infrastructure.
        oand_m_contractor: Optional[Union[list[str], Series[str], str]]
            Name of the company responsible for operations and maintenance (O&M) of the project. This entity manages day-to-day functioning, repairs, and ongoing performance.
        oand_m_contract_start_date: Optional[date]
            Full date when the operations and maintenance contract is scheduled to begin or was initiated. Used to establish the operational responsibility timeline. (MM/DD/YYYY)
        oand_m_contract_start_date_lt: Optional[date]
            Filter records where oand m contract start date is less than the supplied date.
        oand_m_contract_start_date_lte: Optional[date]
            Filter records where oand m contract start date is less than or equal to the supplied date.
        oand_m_contract_start_date_gt: Optional[date]
            Filter records where oand m contract start date is greater than the supplied date.
        oand_m_contract_start_date_gte: Optional[date]
            Filter records where oand m contract start date is greater than or equal to the supplied date.
        oand_m_duration_year: Optional[Union[list[str], Series[str], str]]
            Duration (in years) of the operations and maintenance (O&M) contract.
        oand_m_contract_end_date: Optional[date]
            Full date when the operations and maintenance (O&M) contract is scheduled to end. Calculated by adding the duration in years to the contract start date. (MM/DD/YYYY)
        oand_m_contract_end_date_lt: Optional[date]
            Filter records where oand m contract end date is less than the supplied date.
        oand_m_contract_end_date_lte: Optional[date]
            Filter records where oand m contract end date is less than or equal to the supplied date.
        oand_m_contract_end_date_gt: Optional[date]
            Filter records where oand m contract end date is greater than the supplied date.
        oand_m_contract_end_date_gte: Optional[date]
            Filter records where oand m contract end date is greater than or equal to the supplied date.
        primary_owner: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies designated as the primary owner of the entity (e.g., factory, port, or project). This entity is allocated a share of the associated capacity and typically plays a lead role in development, operation, or strategic control.
        primary_owner_share: Optional[Union[list[str], Series[str], str]]
            Comma-separated numeric values indicating the ownership share (%) allocated to each primary owner of the entity (e.g., factory, port, or project). The order of values must match the order of primary owners listed. Field may be left blank if ownership is equally distributed or unknown.
        other_owner: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies identified as secondary owners or stakeholders in the entity (e.g., factory, port, or project). These entities do not receive any allocation of the associated capacity but may participate in development, financing, or shared control.
        legacy_owner: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies previously designated as owner(s) of the entity (e.g., factory, port, or project). Used to capture historical ownership information no longer active in the current period.
        offtake_name: Optional[Union[list[str], Series[str], str]]
            Name assigned to the offtake contract. Includes distinguishing details to uniquely identify the contract
        p_v_project_inverter_supplier: Optional[Union[list[str], Series[str], str]]
            Name of the company responsible for supplying the inverters used in solar PV project.
        p_v_module_supplier: Optional[Union[list[str], Series[str], str]]
            Name of the company supplying PV modules to the solar project. This entity is responsible for delivering the photovoltaic panels used for energy generation.
        p_v_project_mount_supplier: Optional[Union[list[str], Series[str], str]]
            Name of the company responsible for supplying the mounting structure used in the solar PV project.
        created_time: Optional[date]
            Timestamp indicating when the factory record was first created in the system. Important for version tracking, internal audits, and source accountability.
        created_time_lt: Optional[date]
            Filter records where created time is less than the supplied date.
        created_time_lte: Optional[date]
            Filter records where created time is less than or equal to the supplied date.
        created_time_gt: Optional[date]
            Filter records where created time is greater than the supplied date.
        created_time_gte: Optional[date]
            Filter records where created time is greater than or equal to the supplied date.
        modified_time: Optional[date]
            Timestamp of the most recent update made to the factory record. Ensures traceability of changes.
        modified_time_lt: Optional[date]
            Filter records where modified time is less than the supplied date.
        modified_time_lte: Optional[date]
            Filter records where modified time is less than or equal to the supplied date.
        modified_time_gt: Optional[date]
            Filter records where modified time is greater than the supplied date.
        modified_time_gte: Optional[date]
            Filter records where modified time is greater than or equal to the supplied date.
        filter_exp: Optional[str]
            Optional filter expression appended to filters generated from the other arguments.
        page: int
            Page number to retrieve.
        page_size: int
            Maximum number of records to retrieve per page.
        raw: bool
            When True, return the raw requests Response instead of a DataFrame.
        paginate: bool
            When True, retrieve all available pages.

        Returns
        -------
        DataFrame or Response
            A normalized pandas DataFrame, or the raw response when ``raw=True``."""
        filter_params: list[str] = []
        filter_params.append(list_to_filter("projectName", project_name))
        filter_params.append(list_to_filter("projectNameNative", project_name_native))
        filter_params.append(list_to_filter("projectPhase", project_phase))
        filter_params.append(list_to_filter("projectNameFull", project_name_full))
        filter_params.append(list_to_filter("recordID", record_id))
        filter_params.append(list_to_filter("technology", technology))
        filter_params.append(list_to_filter("technologyMajor", technology_major))
        filter_params.append(
            list_to_filter("technologiesPresent", technologies_present)
        )
        filter_params.append(list_to_filter("isHybridProject", is_hybrid_project))
        filter_params.append(list_to_filter("tenderName", tender_name))
        filter_params.append(list_to_filter("isTenderedProject", is_tendered_project))
        filter_params.append(list_to_filter("geography", geography))
        filter_params.append(list_to_filter("isoRtoRegion", iso_rto_region))
        filter_params.append(list_to_filter("regionMinor", region_minor))
        filter_params.append(list_to_filter("regionMajor", region_major))
        filter_params.append(list_to_filter("stateProvince", state_province))
        filter_params.append(list_to_filter("cityCounty", city_county))
        filter_params.append(list_to_filter("latitude", latitude))
        filter_params.append(list_to_filter("longitude", longitude))
        filter_params.append(list_to_filter("projectStatus", project_status))
        filter_params.append(list_to_filter("projectStatusMajor", project_status_major))
        filter_params.append(list_to_filter("projectCapacityUOM", project_capacity_uom))
        filter_params.append(list_to_filter("projectCapacityAC", project_capacity_ac))
        filter_params.append(list_to_filter("projectCapacityDC", project_capacity_dc))
        filter_params.append(
            list_to_filter("pVProjectDCToACRatio", p_v_project_dc_to_ac_ratio)
        )
        filter_params.append(
            list_to_filter("pVProjectMicrogrid", p_v_project_microgrid)
        )
        filter_params.append(
            list_to_filter("pVProjectInstallationType", p_v_project_installation_type)
        )
        filter_params.append(
            list_to_filter(
                "pVProjectInstallationTypeDetail", p_v_project_installation_type_detail
            )
        )
        filter_params.append(list_to_filter("projectSiting", project_siting))
        filter_params.append(list_to_filter("projectSitingMajor", project_siting_major))
        filter_params.append(
            list_to_filter("pVProjectSitingDetail", p_v_project_siting_detail)
        )
        filter_params.append(
            list_to_filter("pVProjectModuleType", p_v_project_module_type)
        )
        filter_params.append(
            list_to_filter("pVProjectMountingType", p_v_project_mounting_type)
        )
        filter_params.append(
            list_to_filter("pVProjectInverterType", p_v_project_inverter_type)
        )
        filter_params.append(list_to_filter("dateAnnounced", date_announced))
        if date_announced_lt is not None:
            filter_params.append(f'dateAnnounced < "{date_announced_lt}"')
        if date_announced_lte is not None:
            filter_params.append(f'dateAnnounced <= "{date_announced_lte}"')
        if date_announced_gt is not None:
            filter_params.append(f'dateAnnounced > "{date_announced_gt}"')
        if date_announced_gte is not None:
            filter_params.append(f'dateAnnounced >= "{date_announced_gte}"')
        filter_params.append(list_to_filter("yearAnnounced", year_announced))
        filter_params.append(
            list_to_filter("datePermittingCompletion", date_permitting_completion)
        )
        if date_permitting_completion_lt is not None:
            filter_params.append(
                f'datePermittingCompletion < "{date_permitting_completion_lt}"'
            )
        if date_permitting_completion_lte is not None:
            filter_params.append(
                f'datePermittingCompletion <= "{date_permitting_completion_lte}"'
            )
        if date_permitting_completion_gt is not None:
            filter_params.append(
                f'datePermittingCompletion > "{date_permitting_completion_gt}"'
            )
        if date_permitting_completion_gte is not None:
            filter_params.append(
                f'datePermittingCompletion >= "{date_permitting_completion_gte}"'
            )
        filter_params.append(list_to_filter("dateFinanced", date_financed))
        if date_financed_lt is not None:
            filter_params.append(f'dateFinanced < "{date_financed_lt}"')
        if date_financed_lte is not None:
            filter_params.append(f'dateFinanced <= "{date_financed_lte}"')
        if date_financed_gt is not None:
            filter_params.append(f'dateFinanced > "{date_financed_gt}"')
        if date_financed_gte is not None:
            filter_params.append(f'dateFinanced >= "{date_financed_gte}"')
        filter_params.append(list_to_filter("dateConstruction", date_construction))
        if date_construction_lt is not None:
            filter_params.append(f'dateConstruction < "{date_construction_lt}"')
        if date_construction_lte is not None:
            filter_params.append(f'dateConstruction <= "{date_construction_lte}"')
        if date_construction_gt is not None:
            filter_params.append(f'dateConstruction > "{date_construction_gt}"')
        if date_construction_gte is not None:
            filter_params.append(f'dateConstruction >= "{date_construction_gte}"')
        filter_params.append(list_to_filter("dateCompleted", date_completed))
        if date_completed_lt is not None:
            filter_params.append(f'dateCompleted < "{date_completed_lt}"')
        if date_completed_lte is not None:
            filter_params.append(f'dateCompleted <= "{date_completed_lte}"')
        if date_completed_gt is not None:
            filter_params.append(f'dateCompleted > "{date_completed_gt}"')
        if date_completed_gte is not None:
            filter_params.append(f'dateCompleted >= "{date_completed_gte}"')
        filter_params.append(list_to_filter("dateOnline", date_online))
        if date_online_lt is not None:
            filter_params.append(f'dateOnline < "{date_online_lt}"')
        if date_online_lte is not None:
            filter_params.append(f'dateOnline <= "{date_online_lte}"')
        if date_online_gt is not None:
            filter_params.append(f'dateOnline > "{date_online_gt}"')
        if date_online_gte is not None:
            filter_params.append(f'dateOnline >= "{date_online_gte}"')
        filter_params.append(list_to_filter("yearOnline", year_online))
        filter_params.append(list_to_filter("dateOffline", date_offline))
        if date_offline_lt is not None:
            filter_params.append(f'dateOffline < "{date_offline_lt}"')
        if date_offline_lte is not None:
            filter_params.append(f'dateOffline <= "{date_offline_lte}"')
        if date_offline_gt is not None:
            filter_params.append(f'dateOffline > "{date_offline_gt}"')
        if date_offline_gte is not None:
            filter_params.append(f'dateOffline >= "{date_offline_gte}"')
        filter_params.append(list_to_filter("yearOffline", year_offline))
        filter_params.append(list_to_filter("investmentCurrency", investment_currency))
        filter_params.append(list_to_filter("investmentValue", investment_value))
        filter_params.append(list_to_filter("investmentUSDValue", investment_usd_value))
        filter_params.append(
            list_to_filter("capexSupportSchemeName", capex_support_scheme_name)
        )
        filter_params.append(list_to_filter("hasCapexSupport", has_capex_support))
        filter_params.append(list_to_filter("financingCurrency", financing_currency))
        filter_params.append(list_to_filter("financingValue", financing_value))
        filter_params.append(list_to_filter("financingUSDValue", financing_usd_value))
        filter_params.append(list_to_filter("financingProvider", financing_provider))
        filter_params.append(list_to_filter("fundingCurrency", funding_currency))
        filter_params.append(list_to_filter("fundingValue", funding_value))
        filter_params.append(list_to_filter("fundingUSDValue", funding_usd_value))
        filter_params.append(list_to_filter("fundingProvider", funding_provider))
        filter_params.append(
            list_to_filter("projectSPVCompanyName", project_spv_company_name)
        )
        filter_params.append(list_to_filter("developer", developer))
        filter_params.append(list_to_filter("operator", operator))
        filter_params.append(list_to_filter("epcContractor", epc_contractor))
        filter_params.append(list_to_filter("oandMContractor", oand_m_contractor))
        filter_params.append(
            list_to_filter("oandMContractStartDate", oand_m_contract_start_date)
        )
        if oand_m_contract_start_date_lt is not None:
            filter_params.append(
                f'oandMContractStartDate < "{oand_m_contract_start_date_lt}"'
            )
        if oand_m_contract_start_date_lte is not None:
            filter_params.append(
                f'oandMContractStartDate <= "{oand_m_contract_start_date_lte}"'
            )
        if oand_m_contract_start_date_gt is not None:
            filter_params.append(
                f'oandMContractStartDate > "{oand_m_contract_start_date_gt}"'
            )
        if oand_m_contract_start_date_gte is not None:
            filter_params.append(
                f'oandMContractStartDate >= "{oand_m_contract_start_date_gte}"'
            )
        filter_params.append(list_to_filter("oandMDurationYear", oand_m_duration_year))
        filter_params.append(
            list_to_filter("oandMContractEndDate", oand_m_contract_end_date)
        )
        if oand_m_contract_end_date_lt is not None:
            filter_params.append(
                f'oandMContractEndDate < "{oand_m_contract_end_date_lt}"'
            )
        if oand_m_contract_end_date_lte is not None:
            filter_params.append(
                f'oandMContractEndDate <= "{oand_m_contract_end_date_lte}"'
            )
        if oand_m_contract_end_date_gt is not None:
            filter_params.append(
                f'oandMContractEndDate > "{oand_m_contract_end_date_gt}"'
            )
        if oand_m_contract_end_date_gte is not None:
            filter_params.append(
                f'oandMContractEndDate >= "{oand_m_contract_end_date_gte}"'
            )
        filter_params.append(list_to_filter("primaryOwner", primary_owner))
        filter_params.append(list_to_filter("primaryOwnerShare", primary_owner_share))
        filter_params.append(list_to_filter("otherOwner", other_owner))
        filter_params.append(list_to_filter("legacyOwner", legacy_owner))
        filter_params.append(list_to_filter("offtakeName", offtake_name))
        filter_params.append(
            list_to_filter("pVProjectInverterSupplier", p_v_project_inverter_supplier)
        )
        filter_params.append(list_to_filter("pVModuleSupplier", p_v_module_supplier))
        filter_params.append(
            list_to_filter("pVProjectMountSupplier", p_v_project_mount_supplier)
        )
        filter_params.append(list_to_filter("createdTime", created_time))
        if created_time_lt is not None:
            filter_params.append(f'createdTime < "{created_time_lt}"')
        if created_time_lte is not None:
            filter_params.append(f'createdTime <= "{created_time_lte}"')
        if created_time_gt is not None:
            filter_params.append(f'createdTime > "{created_time_gt}"')
        if created_time_gte is not None:
            filter_params.append(f'createdTime >= "{created_time_gte}"')
        filter_params.append(list_to_filter("modifiedTime", modified_time))
        if modified_time_lt is not None:
            filter_params.append(f'modifiedTime < "{modified_time_lt}"')
        if modified_time_lte is not None:
            filter_params.append(f'modifiedTime <= "{modified_time_lte}"')
        if modified_time_gt is not None:
            filter_params.append(f'modifiedTime > "{modified_time_gt}"')
        if modified_time_gte is not None:
            filter_params.append(f'modifiedTime >= "{modified_time_gte}"')
        filter_params = [fp for fp in filter_params if fp != ""]
        if filter_exp is None:
            filter_exp = " AND ".join(filter_params)
        elif filter_params:
            filter_exp = " AND ".join(filter_params) + " AND (" + filter_exp + ")"
        params = {"page": page, "pageSize": page_size, "filter": filter_exp}
        return get_data(
            path="analytics/cet/projects/v1/pv",
            params=params,
            df_fn=self._convert_to_df,
            raw=raw,
            paginate=paginate,
        )

    def get_geothermal(
        self,
        *,
        project_name: Optional[Union[list[str], Series[str], str]] = None,
        project_name_native: Optional[Union[list[str], Series[str], str]] = None,
        project_phase: Optional[Union[list[str], Series[str], str]] = None,
        project_name_full: Optional[Union[list[str], Series[str], str]] = None,
        record_id: Optional[Union[list[str], Series[str], str]] = None,
        technology: Optional[Union[list[str], Series[str], str]] = None,
        technology_major: Optional[Union[list[str], Series[str], str]] = None,
        technologies_present: Optional[Union[list[str], Series[str], str]] = None,
        is_hybrid_project: Optional[Union[list[str], Series[str], str]] = None,
        tender_name: Optional[Union[list[str], Series[str], str]] = None,
        is_tendered_project: Optional[Union[list[str], Series[str], str]] = None,
        geography: Optional[Union[list[str], Series[str], str]] = None,
        iso_rto_region: Optional[Union[list[str], Series[str], str]] = None,
        region_minor: Optional[Union[list[str], Series[str], str]] = None,
        region_major: Optional[Union[list[str], Series[str], str]] = None,
        state_province: Optional[Union[list[str], Series[str], str]] = None,
        city_county: Optional[Union[list[str], Series[str], str]] = None,
        latitude: Optional[Union[list[str], Series[str], str]] = None,
        longitude: Optional[Union[list[str], Series[str], str]] = None,
        project_status: Optional[Union[list[str], Series[str], str]] = None,
        project_status_major: Optional[Union[list[str], Series[str], str]] = None,
        project_capacity_uom: Optional[Union[list[str], Series[str], str]] = None,
        project_capacity_ac: Optional[Union[list[str], Series[str], str]] = None,
        project_capacity_thermal_uom: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        project_capacity_thermal: Optional[Union[list[str], Series[str], str]] = None,
        geo_project_type: Optional[Union[list[str], Series[str], str]] = None,
        geo_project_subsurface_type: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        geo_project_technology: Optional[Union[list[str], Series[str], str]] = None,
        geo_project_technology_major: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        date_announced: Optional[date] = None,
        date_announced_lt: Optional[date] = None,
        date_announced_lte: Optional[date] = None,
        date_announced_gt: Optional[date] = None,
        date_announced_gte: Optional[date] = None,
        year_announced: Optional[Union[list[str], Series[str], str]] = None,
        date_geo_project_exploration_start: Optional[date] = None,
        date_geo_project_exploration_start_lt: Optional[date] = None,
        date_geo_project_exploration_start_lte: Optional[date] = None,
        date_geo_project_exploration_start_gt: Optional[date] = None,
        date_geo_project_exploration_start_gte: Optional[date] = None,
        date_geo_project_exploration_end: Optional[date] = None,
        date_geo_project_exploration_end_lt: Optional[date] = None,
        date_geo_project_exploration_end_lte: Optional[date] = None,
        date_geo_project_exploration_end_gt: Optional[date] = None,
        date_geo_project_exploration_end_gte: Optional[date] = None,
        date_permitting_completion: Optional[date] = None,
        date_permitting_completion_lt: Optional[date] = None,
        date_permitting_completion_lte: Optional[date] = None,
        date_permitting_completion_gt: Optional[date] = None,
        date_permitting_completion_gte: Optional[date] = None,
        date_financed: Optional[date] = None,
        date_financed_lt: Optional[date] = None,
        date_financed_lte: Optional[date] = None,
        date_financed_gt: Optional[date] = None,
        date_financed_gte: Optional[date] = None,
        date_construction: Optional[date] = None,
        date_construction_lt: Optional[date] = None,
        date_construction_lte: Optional[date] = None,
        date_construction_gt: Optional[date] = None,
        date_construction_gte: Optional[date] = None,
        date_completed: Optional[date] = None,
        date_completed_lt: Optional[date] = None,
        date_completed_lte: Optional[date] = None,
        date_completed_gt: Optional[date] = None,
        date_completed_gte: Optional[date] = None,
        date_online: Optional[date] = None,
        date_online_lt: Optional[date] = None,
        date_online_lte: Optional[date] = None,
        date_online_gt: Optional[date] = None,
        date_online_gte: Optional[date] = None,
        year_online: Optional[Union[list[str], Series[str], str]] = None,
        date_offline: Optional[date] = None,
        date_offline_lt: Optional[date] = None,
        date_offline_lte: Optional[date] = None,
        date_offline_gt: Optional[date] = None,
        date_offline_gte: Optional[date] = None,
        year_offline: Optional[Union[list[str], Series[str], str]] = None,
        geo_project_well_quantity_units: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        geo_project_well_depth_meter: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        geo_project_well_temperature_celsius: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        geo_project_well_flow_rate_unit: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        geo_project_well_flow_rate: Optional[Union[list[str], Series[str], str]] = None,
        geo_well_flow_rate_cubic_meter_per_second: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        investment_currency: Optional[Union[list[str], Series[str], str]] = None,
        investment_value: Optional[Union[list[str], Series[str], str]] = None,
        investment_usd_value: Optional[Union[list[str], Series[str], str]] = None,
        capex_support_scheme_name: Optional[Union[list[str], Series[str], str]] = None,
        has_capex_support: Optional[Union[list[str], Series[str], str]] = None,
        financing_currency: Optional[Union[list[str], Series[str], str]] = None,
        financing_value: Optional[Union[list[str], Series[str], str]] = None,
        financing_usd_value: Optional[Union[list[str], Series[str], str]] = None,
        financing_provider: Optional[Union[list[str], Series[str], str]] = None,
        funding_currency: Optional[Union[list[str], Series[str], str]] = None,
        funding_value: Optional[Union[list[str], Series[str], str]] = None,
        funding_usd_value: Optional[Union[list[str], Series[str], str]] = None,
        funding_provider: Optional[Union[list[str], Series[str], str]] = None,
        project_spv_company_name: Optional[Union[list[str], Series[str], str]] = None,
        developer: Optional[Union[list[str], Series[str], str]] = None,
        operator: Optional[Union[list[str], Series[str], str]] = None,
        epc_contractor: Optional[Union[list[str], Series[str], str]] = None,
        oand_m_contractor: Optional[Union[list[str], Series[str], str]] = None,
        oand_m_contract_start_date: Optional[date] = None,
        oand_m_contract_start_date_lt: Optional[date] = None,
        oand_m_contract_start_date_lte: Optional[date] = None,
        oand_m_contract_start_date_gt: Optional[date] = None,
        oand_m_contract_start_date_gte: Optional[date] = None,
        oand_m_duration_year: Optional[Union[list[str], Series[str], str]] = None,
        oand_m_contract_end_date: Optional[date] = None,
        oand_m_contract_end_date_lt: Optional[date] = None,
        oand_m_contract_end_date_lte: Optional[date] = None,
        oand_m_contract_end_date_gt: Optional[date] = None,
        oand_m_contract_end_date_gte: Optional[date] = None,
        primary_owner: Optional[Union[list[str], Series[str], str]] = None,
        primary_owner_share: Optional[Union[list[str], Series[str], str]] = None,
        other_owner: Optional[Union[list[str], Series[str], str]] = None,
        legacy_owner: Optional[Union[list[str], Series[str], str]] = None,
        offtake_name: Optional[Union[list[str], Series[str], str]] = None,
        geothermal_turbine_supplier: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        geo_project_exploration_contractor: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        geo_project_drilling_contractor: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        created_time: Optional[date] = None,
        created_time_lt: Optional[date] = None,
        created_time_lte: Optional[date] = None,
        created_time_gt: Optional[date] = None,
        created_time_gte: Optional[date] = None,
        modified_time: Optional[date] = None,
        modified_time_lt: Optional[date] = None,
        modified_time_lte: Optional[date] = None,
        modified_time_gt: Optional[date] = None,
        modified_time_gte: Optional[date] = None,
        filter_exp: Optional[str] = None,
        page: int = 1,
        page_size: int = 5000,
        raw: bool = False,
        paginate: bool = False,
    ) -> Union[DataFrame, Response]:
        """Get data from the geothermal dataset (Geothermal Projects).

        Table of key data points relating to geothermal power plants, including information on location, capacity, stakeholders, technology, status and more.

        Parameters
        ----------
        project_name: Optional[Union[list[str], Series[str], str]]
            Official or publicly known name of the project. Used for project-level tracking and correlation with asset databases.
        project_name_native: Optional[Union[list[str], Series[str], str]]
            Native or local-language version of the project name, if applicable. Supports regional context and enhances recognition in non-English-speaking markets.
        project_phase: Optional[Union[list[str], Series[str], str]]
            Indicates the specific stage or phase of the project’s development, such as Phase 1, Phase 2, Pilot, or Expansion. For instance it helps differentiate between multiple phases within a single wind farm or cluster.
        project_name_full: Optional[Union[list[str], Series[str], str]]
            Extended full name of the project created by amalgamating the project name with the project phase.
        record_id: Optional[Union[list[str], Series[str], str]]
            A unique alphanumeric identifier assigned to each record using internal naming conventions. The format ensures consistency, deduplication, and cross-system integration. Each ID includes a team/source prefix (e.g., CET), a technology tag (e.g., ESS, WIND, PV), a concept label indicating asset type (e.g., PROJ for project, FAC for factory), and a sequential numeric code (e.g., CETPROJSMR8, CETESSFAC1194)
        technology: Optional[Union[list[str], Series[str], str]]
            The primary energy generation, storage, transmission, or conversion technology associated with the asset or facility.
        technology_major: Optional[Union[list[str], Series[str], str]]
            The top-level category representing the hierarchical parent of the specific technology. It provides a generalized classification of the asset's function within the energy system (e.g., power generation, energy storage, hydrogen production)
        technologies_present: Optional[Union[list[str], Series[str], str]]
            Field listing all technologies deployed within the hybrid project (e.g., Wind, Solar, Energy Storage, Hydrogen). Enables multi-technology tracking and categorization.
        is_hybrid_project: Optional[Union[list[str], Series[str], str]]
            Binary flag (Yes/No) indicating whether the project integrates multiple technologies (e.g., wind-solar hybrid, wind-storage hybrid). Used to identify hybridization in project architecture.
        tender_name: Optional[Union[list[str], Series[str], str]]
            Name of the tender associated with the project.
        is_tendered_project: Optional[Union[list[str], Series[str], str]]
            Indicator of whether the project has gone through a formal tendering process.
        geography: Optional[Union[list[str], Series[str], str]]
            Official S&P Global Ontology classification for geography and regions
        iso_rto_region: Optional[Union[list[str], Series[str], str]]
            Indicates the Independent System Operator (ISO) or Regional Transmission Organization (RTO) jurisdiction the project falls under. Primarily used for U.S.-based projects to classify grid connectivity zones such as PJM, ERCOT, MISO, CAISO, etc. Enables transmission-level segmentation and regulatory analysis.
        region_minor: Optional[Union[list[str], Series[str], str]]
            Subregional grouping derived from Geography to enable structured aggregation and analysis. Examples: Southeast Asia, Central Europe, East Africa.
        region_major: Optional[Union[list[str], Series[str], str]]
            High-level macro-region associated with the Geography, used for global rollups and strategic segmentation. Examples: Asia Pacific, Europe, Middle East & Africa, Americas.
        state_province: Optional[Union[list[str], Series[str], str]]
            Name of the state, province, or equivalent first-level administrative division associated with the geography.
        city_county: Optional[Union[list[str], Series[str], str]]
            Name of the city, municipality, or county where the entity (e.g., factory, plant, project site) is located.
        latitude: Optional[Union[list[str], Series[str], str]]
            Latitude coordinate of the asset location, stored in decimal format.
        longitude: Optional[Union[list[str], Series[str], str]]
            Longitude coordinate of the factory location, stored in decimal format.
        project_status: Optional[Union[list[str], Series[str], str]]
            Granular lifecycle status of the project based on public disclosures or internal tracking. Values reflect specific development stages such as “Announced,” “Permitted,” “Under Construction,” “Operational,” or “Decommissioned.” Serves as the base for categorization into broader lifecycle groups.
        project_status_major: Optional[Union[list[str], Series[str], str]]
            Standardized parent category that groups granular project statuses into broader lifecycle stages such as “Planned,” “Construction,” “Operating,” or “Retired.” Used for simplified filtering and high-level comparison across technologies and geographies.
        project_capacity_uom: Optional[Union[list[str], Series[str], str]]
            Reference to the official S&P Global Ontology unit of measure (e.g., megawatts, metric tons).
        project_capacity_ac: Optional[Union[list[str], Series[str], str]]
            Total installed or planned project capacity measured in megawatts (MW), using the alternating current (AC) rating. This field reflects the grid-facing capacity and is used including in interconnection planning, and capacity market analysis.
        project_capacity_thermal_uom: Optional[Union[list[str], Series[str], str]]
            Specifies the unit of measurement for the thermal capacity of the project, such as megawatts thermal (MWth) or gigajoules per hour (GJ/h).
        project_capacity_thermal: Optional[Union[list[str], Series[str], str]]
            Thermal capacity of the project measured in megawatts thermal (MWth). Represents the amount of heat energy the project is capable of delivering, typically used for heating applications or combined heat and power (CHP) systems.
        geo_project_type: Optional[Union[list[str], Series[str], str]]
            Categorization of the geothermal project based on its output purpose. Common values include “Power plant,” “Heat only,” or “Combined Heat and Power (CHP).” Helps differentiate projects by end-use application and design intent.
        geo_project_subsurface_type: Optional[Union[list[str], Series[str], str]]
            Describes the subsurface geothermal resource type targeted by the project. Typical values include “Hydrothermal,” “Enhanced Geothermal System (EGS),” and “Closed-loop geothermal.” Used to segment projects by reservoir formation and extraction methodology.
        geo_project_technology: Optional[Union[list[str], Series[str], str]]
            Reference field indicating the specific geothermal power conversion technology employed by the project, such as Organic Rankine Cycle (ORC), Kalina Cycle, Single Flash, or Double Flash. Captures technical design for generation systems.
        geo_project_technology_major: Optional[Union[list[str], Series[str], str]]
            Roll-up classification of geothermal conversion technologies into broader types such as “Binary,” “Flash Steam,” or “Direct Heat.” Used for high-level segmentation.
        date_announced: Optional[date]
            Full date when the entity (e.g., factory, asset, equipment supply contract, or project) was publicly announced or disclosed by a stakeholder. (DD/MM/YYYY)
        date_announced_lt: Optional[date]
            Filter records where date announced is less than the supplied date.
        date_announced_lte: Optional[date]
            Filter records where date announced is less than or equal to the supplied date.
        date_announced_gt: Optional[date]
            Filter records where date announced is greater than the supplied date.
        date_announced_gte: Optional[date]
            Filter records where date announced is greater than or equal to the supplied date.
        year_announced: Optional[Union[list[str], Series[str], str]]
            Calendar year in which the entity (e.g., factory, asset, equipment supply contract, or project) was publicly announced. (YYYY)
        date_geo_project_exploration_start: Optional[date]
            Full date when exploration activities (e.g., seismic surveys, test drilling) began at the geothermal project site. Used to track early-stage development milestones. (MM/DD/YYYY)
        date_geo_project_exploration_start_lt: Optional[date]
            Filter records where date geo project exploration start is less than the supplied date.
        date_geo_project_exploration_start_lte: Optional[date]
            Filter records where date geo project exploration start is less than or equal to the supplied date.
        date_geo_project_exploration_start_gt: Optional[date]
            Filter records where date geo project exploration start is greater than the supplied date.
        date_geo_project_exploration_start_gte: Optional[date]
            Filter records where date geo project exploration start is greater than or equal to the supplied date.
        date_geo_project_exploration_end: Optional[date]
            Full date when exploration activities at the geothermal project site concluded. Marks the transition point to appraisal or actual project development phases. (MM/DD/YYYY)
        date_geo_project_exploration_end_lt: Optional[date]
            Filter records where date geo project exploration end is less than the supplied date.
        date_geo_project_exploration_end_lte: Optional[date]
            Filter records where date geo project exploration end is less than or equal to the supplied date.
        date_geo_project_exploration_end_gt: Optional[date]
            Filter records where date geo project exploration end is greater than the supplied date.
        date_geo_project_exploration_end_gte: Optional[date]
            Filter records where date geo project exploration end is greater than or equal to the supplied date.
        date_permitting_completion: Optional[date]
            Full date when the project completed all required permitting or regulatory approvals. Indicates regulatory readiness to proceed to financing or construction. (MM/DD/YYYY)
        date_permitting_completion_lt: Optional[date]
            Filter records where date permitting completion is less than the supplied date.
        date_permitting_completion_lte: Optional[date]
            Filter records where date permitting completion is less than or equal to the supplied date.
        date_permitting_completion_gt: Optional[date]
            Filter records where date permitting completion is greater than the supplied date.
        date_permitting_completion_gte: Optional[date]
            Filter records where date permitting completion is greater than or equal to the supplied date.
        date_financed: Optional[date]
            Full date when the project achieved financial close or secured binding financing commitments. Used to mark the start of execution phase. (MM/DD/YYYY)
        date_financed_lt: Optional[date]
            Filter records where date financed is less than the supplied date.
        date_financed_lte: Optional[date]
            Filter records where date financed is less than or equal to the supplied date.
        date_financed_gt: Optional[date]
            Filter records where date financed is greater than the supplied date.
        date_financed_gte: Optional[date]
            Filter records where date financed is greater than or equal to the supplied date.
        date_construction: Optional[date]
            Full date when construction or physical build-out of the entity (e.g., factory, asset, project) commenced. Typically marks the start of civil works or infrastructure installation. (DD/MM/YYYY)
        date_construction_lt: Optional[date]
            Filter records where date construction is less than the supplied date.
        date_construction_lte: Optional[date]
            Filter records where date construction is less than or equal to the supplied date.
        date_construction_gt: Optional[date]
            Filter records where date construction is greater than the supplied date.
        date_construction_gte: Optional[date]
            Filter records where date construction is greater than or equal to the supplied date.
        date_completed: Optional[date]
            Full date when major construction activities for the project were completed. May precede grid interconnection or commissioning. (MM/DD/YYYY)
        date_completed_lt: Optional[date]
            Filter records where date completed is less than the supplied date.
        date_completed_lte: Optional[date]
            Filter records where date completed is less than or equal to the supplied date.
        date_completed_gt: Optional[date]
            Filter records where date completed is greater than the supplied date.
        date_completed_gte: Optional[date]
            Filter records where date completed is greater than or equal to the supplied date.
        date_online: Optional[date]
            Full date when the project was commissioned and began generating power or delivering product or equipment. Used to confirm the start date for commercial operations.
        date_online_lt: Optional[date]
            Filter records where date online is less than the supplied date.
        date_online_lte: Optional[date]
            Filter records where date online is less than or equal to the supplied date.
        date_online_gt: Optional[date]
            Filter records where date online is greater than the supplied date.
        date_online_gte: Optional[date]
            Filter records where date online is greater than or equal to the supplied date.
        year_online: Optional[Union[list[str], Series[str], str]]
            Calendar year in which the entity (e.g., factory, asset, project) became operational or entered into service. (YYYY)
        date_offline: Optional[date]
            Full date when the entity (e.g., factory, asset, project) ceased operations, was decommissioned, or formally retired. (DD/MM/YYYY)
        date_offline_lt: Optional[date]
            Filter records where date offline is less than the supplied date.
        date_offline_lte: Optional[date]
            Filter records where date offline is less than or equal to the supplied date.
        date_offline_gt: Optional[date]
            Filter records where date offline is greater than the supplied date.
        date_offline_gte: Optional[date]
            Filter records where date offline is greater than or equal to the supplied date.
        year_offline: Optional[Union[list[str], Series[str], str]]
            Calendar year in which the entity (e.g., factory, asset, project) ceased operations, was decommissioned, or formally retired. (YYYY)
        geo_project_well_quantity_units: Optional[Union[list[str], Series[str], str]]
            Number of production and/or injection wells associated with the geothermal project.
        geo_project_well_depth_meter: Optional[Union[list[str], Series[str], str]]
            Average depth (in meters) of geothermal wells at the geothermal project.
        geo_project_well_temperature_celsius: Optional[Union[list[str], Series[str], str]]
            Measured or estimated temperature (in degrees Celsius) of the geothermal fluid extracted from the wells. Useful for assessing plant efficiency and conversion technology.
        geo_project_well_flow_rate_unit: Optional[Union[list[str], Series[str], str]]
            Unit of measurement used to quantify geothermal fluid flow rate (e.g., cubic meters per second, liters per second).
        geo_project_well_flow_rate: Optional[Union[list[str], Series[str], str]]
            Reported flow rate value of geothermal fluid from the project wells. Must be interpreted in conjunction with the unit stored in GeoProjectWellFlowRateUnit.
        geo_well_flow_rate_cubic_meter_per_second: Optional[Union[list[str], Series[str], str]]
            Normalized geothermal fluid flow rate expressed in cubic meters per second. Used to enable cross-project comparison.
        investment_currency: Optional[Union[list[str], Series[str], str]]
            Reference to the official currency associated with the total investment value.
        investment_value: Optional[Union[list[str], Series[str], str]]
            Total investment value associated with the entity, expressed in the designated investment currency. Represents capital expenditure for establishment, procurement, or expansion activities.
        investment_usd_value: Optional[Union[list[str], Series[str], str]]
            Total investment value associated with the entity, expressed in the designated investment currency. Represents capital expenditure for establishment, procurement, or expansion activities.
        capex_support_scheme_name: Optional[Union[list[str], Series[str], str]]
            Name of the capital expenditure (CapEx) support scheme under which the project is funded or incentivized.
        has_capex_support: Optional[Union[list[str], Series[str], str]]
            Binary flag (Yes/No) indicating whether the project receives any capital expenditure (CAPEX) support
        financing_currency: Optional[Union[list[str], Series[str], str]]
            Reference to the official currency associated with the total investment value.
        financing_value: Optional[Union[list[str], Series[str], str]]
            Total financing value associated with the entity, expressed in the designated financing currency. Represents debt-based or repayable capital secured for construction, development, or procurement activities.
        financing_usd_value: Optional[Union[list[str], Series[str], str]]
            Total financing value associated with the entity, expressed in the designated financing currency. Represents debt-based or repayable capital secured for construction, development, or procurement activities.
        financing_provider: Optional[Union[list[str], Series[str], str]]
            Name of the company or financial institution providing financing for the entity (e.g., factory, port, or project). Represents a source of repayable capital such as loans, credit facilities, or structured finance instruments.
        funding_currency: Optional[Union[list[str], Series[str], str]]
            Reference to the official currency associated with the total funding value.
        funding_value: Optional[Union[list[str], Series[str], str]]
            Total funding value associated with the entity, expressed in the designated funding currency. Represents non-repayable capital received through grants, subsidies, or public programs that do not require financial return.
        funding_usd_value: Optional[Union[list[str], Series[str], str]]
            Total funding value associated with the entity, expressed in the designated funding currency. Represents non-repayable capital received through grants, subsidies, or public programs that do not require financial return.
        funding_provider: Optional[Union[list[str], Series[str], str]]
            Name of the organization or agency providing funding for the entity (e.g., factory, port, or project). Represents a source of non-repayable capital such as grants, subsidies, or public incentive programs.
        project_spv_company_name: Optional[Union[list[str], Series[str], str]]
            Name of the Special Purpose Vehicle (SPV) company established specifically for the development, ownership, or operation of the project. SPVs are commonly used for isolating project risks and facilitating financing structures.
        developer: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies responsible for developing the entity (e.g., project, factory, or asset). This field captures the entity that led or coordinated the development process.
        operator: Optional[Union[list[str], Series[str], str]]
            Name of the company responsible for operating the entity (e.g., factory, project, port). This entity oversees day-to-day management, execution, and operational activities.
        epc_contractor: Optional[Union[list[str], Series[str], str]]
            Name of the Engineering, Procurement, and Construction (EPC) contractor responsible for executing the project. This entity oversees turnkey delivery of the infrastructure.
        oand_m_contractor: Optional[Union[list[str], Series[str], str]]
            Name of the company responsible for operations and maintenance (O&M) of the project. This entity manages day-to-day functioning, repairs, and ongoing performance.
        oand_m_contract_start_date: Optional[date]
            Full date when the operations and maintenance contract is scheduled to begin or was initiated. Used to establish the operational responsibility timeline. (MM/DD/YYYY)
        oand_m_contract_start_date_lt: Optional[date]
            Filter records where oand m contract start date is less than the supplied date.
        oand_m_contract_start_date_lte: Optional[date]
            Filter records where oand m contract start date is less than or equal to the supplied date.
        oand_m_contract_start_date_gt: Optional[date]
            Filter records where oand m contract start date is greater than the supplied date.
        oand_m_contract_start_date_gte: Optional[date]
            Filter records where oand m contract start date is greater than or equal to the supplied date.
        oand_m_duration_year: Optional[Union[list[str], Series[str], str]]
            Duration (in years) of the operations and maintenance (O&M) contract.
        oand_m_contract_end_date: Optional[date]
            Full date when the operations and maintenance (O&M) contract is scheduled to end. Calculated by adding the duration in years to the contract start date. (MM/DD/YYYY)
        oand_m_contract_end_date_lt: Optional[date]
            Filter records where oand m contract end date is less than the supplied date.
        oand_m_contract_end_date_lte: Optional[date]
            Filter records where oand m contract end date is less than or equal to the supplied date.
        oand_m_contract_end_date_gt: Optional[date]
            Filter records where oand m contract end date is greater than the supplied date.
        oand_m_contract_end_date_gte: Optional[date]
            Filter records where oand m contract end date is greater than or equal to the supplied date.
        primary_owner: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies designated as the primary owner of the entity (e.g., factory, port, or project). This entity is allocated a share of the associated capacity and typically plays a lead role in development, operation, or strategic control.
        primary_owner_share: Optional[Union[list[str], Series[str], str]]
            Comma-separated numeric values indicating the ownership share (%) allocated to each primary owner of the entity (e.g., factory, port, or project). The order of values must match the order of primary owners listed. Field may be left blank if ownership is equally distributed or unknown.
        other_owner: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies identified as secondary owners or stakeholders in the entity (e.g., factory, port, or project). These entities do not receive any allocation of the associated capacity but may participate in development, financing, or shared control.
        legacy_owner: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies previously designated as owner(s) of the entity (e.g., factory, port, or project). Used to capture historical ownership information no longer active in the current period.
        offtake_name: Optional[Union[list[str], Series[str], str]]
            Name assigned to the offtake contract. Includes distinguishing details to uniquely identify the contract
        geothermal_turbine_supplier: Optional[Union[list[str], Series[str], str]]
            Name of the company responsible for supplying and/or installing the turbine equipment for the geothermal project.
        geo_project_exploration_contractor: Optional[Union[list[str], Series[str], str]]
            Name of the company responsible for conducting exploration activities such as geological surveys, resource assessments, and well siting for the geothermal project.
        geo_project_drilling_contractor: Optional[Union[list[str], Series[str], str]]
            Name of the company responsible for drilling geothermal wells at the project site. Includes contractors specializing in exploratory, production, or reinjection well drilling.
        created_time: Optional[date]
            Timestamp indicating when the factory record was first created in the system. Important for version tracking, internal audits, and source accountability.
        created_time_lt: Optional[date]
            Filter records where created time is less than the supplied date.
        created_time_lte: Optional[date]
            Filter records where created time is less than or equal to the supplied date.
        created_time_gt: Optional[date]
            Filter records where created time is greater than the supplied date.
        created_time_gte: Optional[date]
            Filter records where created time is greater than or equal to the supplied date.
        modified_time: Optional[date]
            Timestamp of the most recent update made to the factory record. Ensures traceability of changes.
        modified_time_lt: Optional[date]
            Filter records where modified time is less than the supplied date.
        modified_time_lte: Optional[date]
            Filter records where modified time is less than or equal to the supplied date.
        modified_time_gt: Optional[date]
            Filter records where modified time is greater than the supplied date.
        modified_time_gte: Optional[date]
            Filter records where modified time is greater than or equal to the supplied date.
        filter_exp: Optional[str]
            Optional filter expression appended to filters generated from the other arguments.
        page: int
            Page number to retrieve.
        page_size: int
            Maximum number of records to retrieve per page.
        raw: bool
            When True, return the raw requests Response instead of a DataFrame.
        paginate: bool
            When True, retrieve all available pages.

        Returns
        -------
        DataFrame or Response
            A normalized pandas DataFrame, or the raw response when ``raw=True``."""
        filter_params: list[str] = []
        filter_params.append(list_to_filter("projectName", project_name))
        filter_params.append(list_to_filter("projectNameNative", project_name_native))
        filter_params.append(list_to_filter("projectPhase", project_phase))
        filter_params.append(list_to_filter("projectNameFull", project_name_full))
        filter_params.append(list_to_filter("recordID", record_id))
        filter_params.append(list_to_filter("technology", technology))
        filter_params.append(list_to_filter("technologyMajor", technology_major))
        filter_params.append(
            list_to_filter("technologiesPresent", technologies_present)
        )
        filter_params.append(list_to_filter("isHybridProject", is_hybrid_project))
        filter_params.append(list_to_filter("tenderName", tender_name))
        filter_params.append(list_to_filter("isTenderedProject", is_tendered_project))
        filter_params.append(list_to_filter("geography", geography))
        filter_params.append(list_to_filter("isoRtoRegion", iso_rto_region))
        filter_params.append(list_to_filter("regionMinor", region_minor))
        filter_params.append(list_to_filter("regionMajor", region_major))
        filter_params.append(list_to_filter("stateProvince", state_province))
        filter_params.append(list_to_filter("cityCounty", city_county))
        filter_params.append(list_to_filter("latitude", latitude))
        filter_params.append(list_to_filter("longitude", longitude))
        filter_params.append(list_to_filter("projectStatus", project_status))
        filter_params.append(list_to_filter("projectStatusMajor", project_status_major))
        filter_params.append(list_to_filter("projectCapacityUOM", project_capacity_uom))
        filter_params.append(list_to_filter("projectCapacityAC", project_capacity_ac))
        filter_params.append(
            list_to_filter("projectCapacityThermalUOM", project_capacity_thermal_uom)
        )
        filter_params.append(
            list_to_filter("projectCapacityThermal", project_capacity_thermal)
        )
        filter_params.append(list_to_filter("geoProjectType", geo_project_type))
        filter_params.append(
            list_to_filter("geoProjectSubsurfaceType", geo_project_subsurface_type)
        )
        filter_params.append(
            list_to_filter("geoProjectTechnology", geo_project_technology)
        )
        filter_params.append(
            list_to_filter("geoProjectTechnologyMajor", geo_project_technology_major)
        )
        filter_params.append(list_to_filter("dateAnnounced", date_announced))
        if date_announced_lt is not None:
            filter_params.append(f'dateAnnounced < "{date_announced_lt}"')
        if date_announced_lte is not None:
            filter_params.append(f'dateAnnounced <= "{date_announced_lte}"')
        if date_announced_gt is not None:
            filter_params.append(f'dateAnnounced > "{date_announced_gt}"')
        if date_announced_gte is not None:
            filter_params.append(f'dateAnnounced >= "{date_announced_gte}"')
        filter_params.append(list_to_filter("yearAnnounced", year_announced))
        filter_params.append(
            list_to_filter(
                "dateGeoProjectExplorationStart", date_geo_project_exploration_start
            )
        )
        if date_geo_project_exploration_start_lt is not None:
            filter_params.append(
                f'dateGeoProjectExplorationStart < "{date_geo_project_exploration_start_lt}"'
            )
        if date_geo_project_exploration_start_lte is not None:
            filter_params.append(
                f'dateGeoProjectExplorationStart <= "{date_geo_project_exploration_start_lte}"'
            )
        if date_geo_project_exploration_start_gt is not None:
            filter_params.append(
                f'dateGeoProjectExplorationStart > "{date_geo_project_exploration_start_gt}"'
            )
        if date_geo_project_exploration_start_gte is not None:
            filter_params.append(
                f'dateGeoProjectExplorationStart >= "{date_geo_project_exploration_start_gte}"'
            )
        filter_params.append(
            list_to_filter(
                "dateGeoProjectExplorationEnd", date_geo_project_exploration_end
            )
        )
        if date_geo_project_exploration_end_lt is not None:
            filter_params.append(
                f'dateGeoProjectExplorationEnd < "{date_geo_project_exploration_end_lt}"'
            )
        if date_geo_project_exploration_end_lte is not None:
            filter_params.append(
                f'dateGeoProjectExplorationEnd <= "{date_geo_project_exploration_end_lte}"'
            )
        if date_geo_project_exploration_end_gt is not None:
            filter_params.append(
                f'dateGeoProjectExplorationEnd > "{date_geo_project_exploration_end_gt}"'
            )
        if date_geo_project_exploration_end_gte is not None:
            filter_params.append(
                f'dateGeoProjectExplorationEnd >= "{date_geo_project_exploration_end_gte}"'
            )
        filter_params.append(
            list_to_filter("datePermittingCompletion", date_permitting_completion)
        )
        if date_permitting_completion_lt is not None:
            filter_params.append(
                f'datePermittingCompletion < "{date_permitting_completion_lt}"'
            )
        if date_permitting_completion_lte is not None:
            filter_params.append(
                f'datePermittingCompletion <= "{date_permitting_completion_lte}"'
            )
        if date_permitting_completion_gt is not None:
            filter_params.append(
                f'datePermittingCompletion > "{date_permitting_completion_gt}"'
            )
        if date_permitting_completion_gte is not None:
            filter_params.append(
                f'datePermittingCompletion >= "{date_permitting_completion_gte}"'
            )
        filter_params.append(list_to_filter("dateFinanced", date_financed))
        if date_financed_lt is not None:
            filter_params.append(f'dateFinanced < "{date_financed_lt}"')
        if date_financed_lte is not None:
            filter_params.append(f'dateFinanced <= "{date_financed_lte}"')
        if date_financed_gt is not None:
            filter_params.append(f'dateFinanced > "{date_financed_gt}"')
        if date_financed_gte is not None:
            filter_params.append(f'dateFinanced >= "{date_financed_gte}"')
        filter_params.append(list_to_filter("dateConstruction", date_construction))
        if date_construction_lt is not None:
            filter_params.append(f'dateConstruction < "{date_construction_lt}"')
        if date_construction_lte is not None:
            filter_params.append(f'dateConstruction <= "{date_construction_lte}"')
        if date_construction_gt is not None:
            filter_params.append(f'dateConstruction > "{date_construction_gt}"')
        if date_construction_gte is not None:
            filter_params.append(f'dateConstruction >= "{date_construction_gte}"')
        filter_params.append(list_to_filter("dateCompleted", date_completed))
        if date_completed_lt is not None:
            filter_params.append(f'dateCompleted < "{date_completed_lt}"')
        if date_completed_lte is not None:
            filter_params.append(f'dateCompleted <= "{date_completed_lte}"')
        if date_completed_gt is not None:
            filter_params.append(f'dateCompleted > "{date_completed_gt}"')
        if date_completed_gte is not None:
            filter_params.append(f'dateCompleted >= "{date_completed_gte}"')
        filter_params.append(list_to_filter("dateOnline", date_online))
        if date_online_lt is not None:
            filter_params.append(f'dateOnline < "{date_online_lt}"')
        if date_online_lte is not None:
            filter_params.append(f'dateOnline <= "{date_online_lte}"')
        if date_online_gt is not None:
            filter_params.append(f'dateOnline > "{date_online_gt}"')
        if date_online_gte is not None:
            filter_params.append(f'dateOnline >= "{date_online_gte}"')
        filter_params.append(list_to_filter("yearOnline", year_online))
        filter_params.append(list_to_filter("dateOffline", date_offline))
        if date_offline_lt is not None:
            filter_params.append(f'dateOffline < "{date_offline_lt}"')
        if date_offline_lte is not None:
            filter_params.append(f'dateOffline <= "{date_offline_lte}"')
        if date_offline_gt is not None:
            filter_params.append(f'dateOffline > "{date_offline_gt}"')
        if date_offline_gte is not None:
            filter_params.append(f'dateOffline >= "{date_offline_gte}"')
        filter_params.append(list_to_filter("yearOffline", year_offline))
        filter_params.append(
            list_to_filter(
                "geoProjectWellQuantityUnits", geo_project_well_quantity_units
            )
        )
        filter_params.append(
            list_to_filter("geoProjectWellDepthMeter", geo_project_well_depth_meter)
        )
        filter_params.append(
            list_to_filter(
                "geoProjectWellTemperatureCelsius", geo_project_well_temperature_celsius
            )
        )
        filter_params.append(
            list_to_filter(
                "geoProjectWellFlowRateUnit", geo_project_well_flow_rate_unit
            )
        )
        filter_params.append(
            list_to_filter("geoProjectWellFlowRate", geo_project_well_flow_rate)
        )
        filter_params.append(
            list_to_filter(
                "geoWellFlowRateCubicMeterPerSecond",
                geo_well_flow_rate_cubic_meter_per_second,
            )
        )
        filter_params.append(list_to_filter("investmentCurrency", investment_currency))
        filter_params.append(list_to_filter("investmentValue", investment_value))
        filter_params.append(list_to_filter("investmentUSDValue", investment_usd_value))
        filter_params.append(
            list_to_filter("capexSupportSchemeName", capex_support_scheme_name)
        )
        filter_params.append(list_to_filter("hasCapexSupport", has_capex_support))
        filter_params.append(list_to_filter("financingCurrency", financing_currency))
        filter_params.append(list_to_filter("financingValue", financing_value))
        filter_params.append(list_to_filter("financingUSDValue", financing_usd_value))
        filter_params.append(list_to_filter("financingProvider", financing_provider))
        filter_params.append(list_to_filter("fundingCurrency", funding_currency))
        filter_params.append(list_to_filter("fundingValue", funding_value))
        filter_params.append(list_to_filter("fundingUSDValue", funding_usd_value))
        filter_params.append(list_to_filter("fundingProvider", funding_provider))
        filter_params.append(
            list_to_filter("projectSPVCompanyName", project_spv_company_name)
        )
        filter_params.append(list_to_filter("developer", developer))
        filter_params.append(list_to_filter("operator", operator))
        filter_params.append(list_to_filter("epcContractor", epc_contractor))
        filter_params.append(list_to_filter("oandMContractor", oand_m_contractor))
        filter_params.append(
            list_to_filter("oandMContractStartDate", oand_m_contract_start_date)
        )
        if oand_m_contract_start_date_lt is not None:
            filter_params.append(
                f'oandMContractStartDate < "{oand_m_contract_start_date_lt}"'
            )
        if oand_m_contract_start_date_lte is not None:
            filter_params.append(
                f'oandMContractStartDate <= "{oand_m_contract_start_date_lte}"'
            )
        if oand_m_contract_start_date_gt is not None:
            filter_params.append(
                f'oandMContractStartDate > "{oand_m_contract_start_date_gt}"'
            )
        if oand_m_contract_start_date_gte is not None:
            filter_params.append(
                f'oandMContractStartDate >= "{oand_m_contract_start_date_gte}"'
            )
        filter_params.append(list_to_filter("oandMDurationYear", oand_m_duration_year))
        filter_params.append(
            list_to_filter("oandMContractEndDate", oand_m_contract_end_date)
        )
        if oand_m_contract_end_date_lt is not None:
            filter_params.append(
                f'oandMContractEndDate < "{oand_m_contract_end_date_lt}"'
            )
        if oand_m_contract_end_date_lte is not None:
            filter_params.append(
                f'oandMContractEndDate <= "{oand_m_contract_end_date_lte}"'
            )
        if oand_m_contract_end_date_gt is not None:
            filter_params.append(
                f'oandMContractEndDate > "{oand_m_contract_end_date_gt}"'
            )
        if oand_m_contract_end_date_gte is not None:
            filter_params.append(
                f'oandMContractEndDate >= "{oand_m_contract_end_date_gte}"'
            )
        filter_params.append(list_to_filter("primaryOwner", primary_owner))
        filter_params.append(list_to_filter("primaryOwnerShare", primary_owner_share))
        filter_params.append(list_to_filter("otherOwner", other_owner))
        filter_params.append(list_to_filter("legacyOwner", legacy_owner))
        filter_params.append(list_to_filter("offtakeName", offtake_name))
        filter_params.append(
            list_to_filter("geothermalTurbineSupplier", geothermal_turbine_supplier)
        )
        filter_params.append(
            list_to_filter(
                "geoProjectExplorationContractor", geo_project_exploration_contractor
            )
        )
        filter_params.append(
            list_to_filter(
                "geoProjectDrillingContractor", geo_project_drilling_contractor
            )
        )
        filter_params.append(list_to_filter("createdTime", created_time))
        if created_time_lt is not None:
            filter_params.append(f'createdTime < "{created_time_lt}"')
        if created_time_lte is not None:
            filter_params.append(f'createdTime <= "{created_time_lte}"')
        if created_time_gt is not None:
            filter_params.append(f'createdTime > "{created_time_gt}"')
        if created_time_gte is not None:
            filter_params.append(f'createdTime >= "{created_time_gte}"')
        filter_params.append(list_to_filter("modifiedTime", modified_time))
        if modified_time_lt is not None:
            filter_params.append(f'modifiedTime < "{modified_time_lt}"')
        if modified_time_lte is not None:
            filter_params.append(f'modifiedTime <= "{modified_time_lte}"')
        if modified_time_gt is not None:
            filter_params.append(f'modifiedTime > "{modified_time_gt}"')
        if modified_time_gte is not None:
            filter_params.append(f'modifiedTime >= "{modified_time_gte}"')
        filter_params = [fp for fp in filter_params if fp != ""]
        if filter_exp is None:
            filter_exp = " AND ".join(filter_params)
        elif filter_params:
            filter_exp = " AND ".join(filter_params) + " AND (" + filter_exp + ")"
        params = {"page": page, "pageSize": page_size, "filter": filter_exp}
        return get_data(
            path="analytics/cet/projects/v1/geothermal",
            params=params,
            df_fn=self._convert_to_df,
            raw=raw,
            paginate=paginate,
        )

    def get_smr(
        self,
        *,
        project_name: Optional[Union[list[str], Series[str], str]] = None,
        project_name_native: Optional[Union[list[str], Series[str], str]] = None,
        project_phase: Optional[Union[list[str], Series[str], str]] = None,
        project_name_full: Optional[Union[list[str], Series[str], str]] = None,
        record_id: Optional[Union[list[str], Series[str], str]] = None,
        technology: Optional[Union[list[str], Series[str], str]] = None,
        technology_major: Optional[Union[list[str], Series[str], str]] = None,
        technologies_present: Optional[Union[list[str], Series[str], str]] = None,
        is_hybrid_project: Optional[Union[list[str], Series[str], str]] = None,
        tender_name: Optional[Union[list[str], Series[str], str]] = None,
        is_tendered_project: Optional[Union[list[str], Series[str], str]] = None,
        geography: Optional[Union[list[str], Series[str], str]] = None,
        iso_rto_region: Optional[Union[list[str], Series[str], str]] = None,
        region_minor: Optional[Union[list[str], Series[str], str]] = None,
        region_major: Optional[Union[list[str], Series[str], str]] = None,
        state_province: Optional[Union[list[str], Series[str], str]] = None,
        city_county: Optional[Union[list[str], Series[str], str]] = None,
        latitude: Optional[Union[list[str], Series[str], str]] = None,
        longitude: Optional[Union[list[str], Series[str], str]] = None,
        project_status: Optional[Union[list[str], Series[str], str]] = None,
        project_status_major: Optional[Union[list[str], Series[str], str]] = None,
        project_capacity_uom: Optional[Union[list[str], Series[str], str]] = None,
        project_capacity_ac: Optional[Union[list[str], Series[str], str]] = None,
        project_capacity_thermal: Optional[Union[list[str], Series[str], str]] = None,
        s_mr_project_design_life_year: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        is_conceptual_smr_design: Optional[Union[list[str], Series[str], str]] = None,
        s_mr_design_name: Optional[Union[list[str], Series[str], str]] = None,
        s_mr_design_geography: Optional[Union[list[str], Series[str], str]] = None,
        s_mr_design_region_major: Optional[Union[list[str], Series[str], str]] = None,
        s_mr_design_developer: Optional[Union[list[str], Series[str], str]] = None,
        s_mr_design_status: Optional[Union[list[str], Series[str], str]] = None,
        s_mr_design_standard_capacity_mw: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        s_mr_design_technology: Optional[Union[list[str], Series[str], str]] = None,
        s_mr_design_circulation: Optional[Union[list[str], Series[str], str]] = None,
        s_mr_design_coolant: Optional[Union[list[str], Series[str], str]] = None,
        s_mr_design_coolant_details: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        s_mr_design_moderator: Optional[Union[list[str], Series[str], str]] = None,
        s_mr_design_fuel_type: Optional[Union[list[str], Series[str], str]] = None,
        s_mr_design_refueling_cycle_min_days: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        s_mr_design_refueling_cycle_max_days: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        s_mr_project_application_sector: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        s_mr_project_application_detail: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        date_announced: Optional[date] = None,
        date_announced_lt: Optional[date] = None,
        date_announced_lte: Optional[date] = None,
        date_announced_gt: Optional[date] = None,
        date_announced_gte: Optional[date] = None,
        year_announced: Optional[Union[list[str], Series[str], str]] = None,
        date_permitting_completion: Optional[date] = None,
        date_permitting_completion_lt: Optional[date] = None,
        date_permitting_completion_lte: Optional[date] = None,
        date_permitting_completion_gt: Optional[date] = None,
        date_permitting_completion_gte: Optional[date] = None,
        date_financed: Optional[date] = None,
        date_financed_lt: Optional[date] = None,
        date_financed_lte: Optional[date] = None,
        date_financed_gt: Optional[date] = None,
        date_financed_gte: Optional[date] = None,
        date_construction: Optional[date] = None,
        date_construction_lt: Optional[date] = None,
        date_construction_lte: Optional[date] = None,
        date_construction_gt: Optional[date] = None,
        date_construction_gte: Optional[date] = None,
        date_completed: Optional[date] = None,
        date_completed_lt: Optional[date] = None,
        date_completed_lte: Optional[date] = None,
        date_completed_gt: Optional[date] = None,
        date_completed_gte: Optional[date] = None,
        date_online: Optional[date] = None,
        date_online_lt: Optional[date] = None,
        date_online_lte: Optional[date] = None,
        date_online_gt: Optional[date] = None,
        date_online_gte: Optional[date] = None,
        year_online: Optional[Union[list[str], Series[str], str]] = None,
        date_offline: Optional[date] = None,
        date_offline_lt: Optional[date] = None,
        date_offline_lte: Optional[date] = None,
        date_offline_gt: Optional[date] = None,
        date_offline_gte: Optional[date] = None,
        year_offline: Optional[Union[list[str], Series[str], str]] = None,
        investment_currency: Optional[Union[list[str], Series[str], str]] = None,
        investment_value: Optional[Union[list[str], Series[str], str]] = None,
        investment_usd_value: Optional[Union[list[str], Series[str], str]] = None,
        capex_support_scheme_name: Optional[Union[list[str], Series[str], str]] = None,
        has_capex_support: Optional[Union[list[str], Series[str], str]] = None,
        financing_currency: Optional[Union[list[str], Series[str], str]] = None,
        financing_value: Optional[Union[list[str], Series[str], str]] = None,
        financing_usd_value: Optional[Union[list[str], Series[str], str]] = None,
        financing_provider: Optional[Union[list[str], Series[str], str]] = None,
        funding_currency: Optional[Union[list[str], Series[str], str]] = None,
        funding_value: Optional[Union[list[str], Series[str], str]] = None,
        funding_usd_value: Optional[Union[list[str], Series[str], str]] = None,
        funding_provider: Optional[Union[list[str], Series[str], str]] = None,
        project_spv_company_name: Optional[Union[list[str], Series[str], str]] = None,
        developer: Optional[Union[list[str], Series[str], str]] = None,
        operator: Optional[Union[list[str], Series[str], str]] = None,
        epc_contractor: Optional[Union[list[str], Series[str], str]] = None,
        oand_m_contractor: Optional[Union[list[str], Series[str], str]] = None,
        oand_m_contract_start_date: Optional[date] = None,
        oand_m_contract_start_date_lt: Optional[date] = None,
        oand_m_contract_start_date_lte: Optional[date] = None,
        oand_m_contract_start_date_gt: Optional[date] = None,
        oand_m_contract_start_date_gte: Optional[date] = None,
        oand_m_duration_year: Optional[Union[list[str], Series[str], str]] = None,
        oand_m_contract_end_date: Optional[date] = None,
        oand_m_contract_end_date_lt: Optional[date] = None,
        oand_m_contract_end_date_lte: Optional[date] = None,
        oand_m_contract_end_date_gt: Optional[date] = None,
        oand_m_contract_end_date_gte: Optional[date] = None,
        primary_owner: Optional[Union[list[str], Series[str], str]] = None,
        primary_owner_share: Optional[Union[list[str], Series[str], str]] = None,
        other_owner: Optional[Union[list[str], Series[str], str]] = None,
        legacy_owner: Optional[Union[list[str], Series[str], str]] = None,
        offtake_name: Optional[Union[list[str], Series[str], str]] = None,
        created_time: Optional[date] = None,
        created_time_lt: Optional[date] = None,
        created_time_lte: Optional[date] = None,
        created_time_gt: Optional[date] = None,
        created_time_gte: Optional[date] = None,
        modified_time: Optional[date] = None,
        modified_time_lt: Optional[date] = None,
        modified_time_lte: Optional[date] = None,
        modified_time_gt: Optional[date] = None,
        modified_time_gte: Optional[date] = None,
        filter_exp: Optional[str] = None,
        page: int = 1,
        page_size: int = 5000,
        raw: bool = False,
        paginate: bool = False,
    ) -> Union[DataFrame, Response]:
        """Get data from the smr dataset (Small Modular Reactor Projects).

        Table of key data points relating to small modular reactor power plants, including information on location, capacity, stakeholders, technology, status and more.

        Parameters
        ----------
        project_name: Optional[Union[list[str], Series[str], str]]
            Official or publicly known name of the project. Used for project-level tracking and correlation with asset databases.
        project_name_native: Optional[Union[list[str], Series[str], str]]
            Native or local-language version of the project name, if applicable. Supports regional context and enhances recognition in non-English-speaking markets.
        project_phase: Optional[Union[list[str], Series[str], str]]
            Indicates the specific stage or phase of the project’s development, such as Phase 1, Phase 2, Pilot, or Expansion. For instance it helps differentiate between multiple phases within a single wind farm or cluster.
        project_name_full: Optional[Union[list[str], Series[str], str]]
            Extended full name of the project created by amalgamating the project name with the project phase.
        record_id: Optional[Union[list[str], Series[str], str]]
            A unique alphanumeric identifier assigned to each record using internal naming conventions. The format ensures consistency, deduplication, and cross-system integration. Each ID includes a team/source prefix (e.g., CET), a technology tag (e.g., ESS, WIND, PV), a concept label indicating asset type (e.g., PROJ for project, FAC for factory), and a sequential numeric code (e.g., CETPROJSMR8, CETESSFAC1194)
        technology: Optional[Union[list[str], Series[str], str]]
            The primary energy generation, storage, transmission, or conversion technology associated with the asset or facility.
        technology_major: Optional[Union[list[str], Series[str], str]]
            The top-level category representing the hierarchical parent of the specific technology. It provides a generalized classification of the asset's function within the energy system (e.g., power generation, energy storage, hydrogen production)
        technologies_present: Optional[Union[list[str], Series[str], str]]
            Field listing all technologies deployed within the hybrid project (e.g., Wind, Solar, Energy Storage, Hydrogen). Enables multi-technology tracking and categorization.
        is_hybrid_project: Optional[Union[list[str], Series[str], str]]
            Binary flag (Yes/No) indicating whether the project integrates multiple technologies (e.g., wind-solar hybrid, wind-storage hybrid). Used to identify hybridization in project architecture.
        tender_name: Optional[Union[list[str], Series[str], str]]
            Name of the tender associated with the project.
        is_tendered_project: Optional[Union[list[str], Series[str], str]]
            Indicator of whether the project has gone through a formal tendering process.
        geography: Optional[Union[list[str], Series[str], str]]
            Official S&P Global Ontology classification for geography and regions
        iso_rto_region: Optional[Union[list[str], Series[str], str]]
            Indicates the Independent System Operator (ISO) or Regional Transmission Organization (RTO) jurisdiction the project falls under. Primarily used for U.S.-based projects to classify grid connectivity zones such as PJM, ERCOT, MISO, CAISO, etc. Enables transmission-level segmentation and regulatory analysis.
        region_minor: Optional[Union[list[str], Series[str], str]]
            Subregional grouping derived from Geography to enable structured aggregation and analysis. Examples: Southeast Asia, Central Europe, East Africa.
        region_major: Optional[Union[list[str], Series[str], str]]
            High-level macro-region associated with the Geography, used for global rollups and strategic segmentation. Examples: Asia Pacific, Europe, Middle East & Africa, Americas.
        state_province: Optional[Union[list[str], Series[str], str]]
            Name of the state, province, or equivalent first-level administrative division associated with the geography.
        city_county: Optional[Union[list[str], Series[str], str]]
            Name of the city, municipality, or county where the entity (e.g., factory, plant, project site) is located.
        latitude: Optional[Union[list[str], Series[str], str]]
            Latitude coordinate of the asset location, stored in decimal format.
        longitude: Optional[Union[list[str], Series[str], str]]
            Longitude coordinate of the factory location, stored in decimal format.
        project_status: Optional[Union[list[str], Series[str], str]]
            Granular lifecycle status of the project based on public disclosures or internal tracking. Values reflect specific development stages such as “Announced,” “Permitted,” “Under Construction,” “Operational,” or “Decommissioned.” Serves as the base for categorization into broader lifecycle groups.
        project_status_major: Optional[Union[list[str], Series[str], str]]
            Standardized parent category that groups granular project statuses into broader lifecycle stages such as “Planned,” “Construction,” “Operating,” or “Retired.” Used for simplified filtering and high-level comparison across technologies and geographies.
        project_capacity_uom: Optional[Union[list[str], Series[str], str]]
            Reference to the official S&P Global Ontology unit of measure (e.g., megawatts, metric tons).
        project_capacity_ac: Optional[Union[list[str], Series[str], str]]
            Total installed or planned project capacity measured in megawatts (MW), using the alternating current (AC) rating. This field reflects the grid-facing capacity and is used including in interconnection planning, and capacity market analysis.
        project_capacity_thermal: Optional[Union[list[str], Series[str], str]]
            Thermal capacity of the project measured in megawatts thermal (MWth). Represents the amount of heat energy the project is capable of delivering, typically used for heating applications or combined heat and power (CHP) systems.
        s_mr_project_design_life_year: Optional[Union[list[str], Series[str], str]]
            The expected lifespan of the SMR plant, measured in years.
        is_conceptual_smr_design: Optional[Union[list[str], Series[str], str]]
            Yes/No flag indicating whether the SMR design is still at a conceptual or pre-commercial stage. Used to distinguish unproven or early-stage designs from those under development, licensed, or operational.
        s_mr_design_name: Optional[Union[list[str], Series[str], str]]
            Field linking to a standardized list of small modular reactor (SMR) design names (e.g., RUTA-70, BANDI-60, AHTR-100). Enables consistent classification of SMR technologies across datasets.
        s_mr_design_geography: Optional[Union[list[str], Series[str], str]]
            Country or geography where the SMR design was developed or first originated.
        s_mr_design_region_major: Optional[Union[list[str], Series[str], str]]
            High-level regional grouping derived from SMRDesignGeography used for global rollups and strategic segmentation. Examples: Asia Pacific, Europe, Middle East & Africa, Americas.
        s_mr_design_developer: Optional[Union[list[str], Series[str], str]]
            Name of the company, consortium, or institution responsible for developing the SMR design. Represents the lead design authority and is used to track corporate involvement in SMR technology innovation.
        s_mr_design_status: Optional[Union[list[str], Series[str], str]]
            Development status of the SMR design. Typical values include Early or Advanced development, Under constrution or Operating, and if the test facility is Operating or Under construction. Enables lifecycle tracking of SMR designs across commercialization stages.
        s_mr_design_standard_capacity_mw: Optional[Union[list[str], Series[str], str]]
            Nameplate or standard rated capacity (in megawatts) of a single reactor unit for the SMR design. Used to compare output size across different SMR designs.
        s_mr_design_technology: Optional[Union[list[str], Series[str], str]]
            Describes the nuclear technology family of the SMR design (e.g., Molten salt reactor, High temperature gas cooled). Enables classification based on reactor physics, fuel cycle, and thermal conversion characteristics.
        s_mr_design_circulation: Optional[Union[list[str], Series[str], str]]
            Indicates whether the SMR design uses natural circulation or forced circulation for primary coolant flow. Important for safety analysis and passive system classification.
        s_mr_design_coolant: Optional[Union[list[str], Series[str], str]]
            Primary coolant medium used in the SMR design (e.g., Water, Helium, Sodium or Liquid Metal, Molten Salt, Lead-Bismuth Eutectic). Identifies the substance responsible for heat transfer from the reactor core.
        s_mr_design_coolant_details: Optional[Union[list[str], Series[str], str]]
            Additional detail on the coolant type or its composition, pressure, temperature, or flow regime. Used to capture nuanced design parameters relevant for engineering or regulatory analysis.
        s_mr_design_moderator: Optional[Union[list[str], Series[str], str]]
            Material used as a neutron moderator in the SMR design (e.g., Light Water, Graphite, Heavy Water, None). Helps determine the neutron energy spectrum and fuel utilization characteristics.
        s_mr_design_fuel_type: Optional[Union[list[str], Series[str], str]]
            Describes the primary fuel type used in the SMR design (e.g., UO₂, TRISO, MOX, HALEU). Provides insight into enrichment levels, refueling needs, and supply chain requirements.
        s_mr_design_refueling_cycle_min_days: Optional[Union[list[str], Series[str], str]]
            Minimum duration (in days) of the SMR design’s refueling cycle. Indicates the shortest interval at which the reactor core requires fuel replacement under standard operation.
        s_mr_design_refueling_cycle_max_days: Optional[Union[list[str], Series[str], str]]
            Maximum duration (in days) of the SMR design’s refueling cycle. Indicates the maximum interval at which the reactor core requires fuel replacement.
        s_mr_project_application_sector: Optional[Union[list[str], Series[str], str]]
            Primary sector in which the SMR project is intended to operate (e.g., Electricity, Industrial Process Heat, District Heating, Hydrogen Production, Desalination).
        s_mr_project_application_detail: Optional[Union[list[str], Series[str], str]]
            More detailed narrative or categorization of the SMR project's intended use case (e.g., cogeneration for steel plant, modular desalination, baseload power for mining operations).
        date_announced: Optional[date]
            Full date when the entity (e.g., factory, asset, equipment supply contract, or project) was publicly announced or disclosed by a stakeholder. (DD/MM/YYYY)
        date_announced_lt: Optional[date]
            Filter records where date announced is less than the supplied date.
        date_announced_lte: Optional[date]
            Filter records where date announced is less than or equal to the supplied date.
        date_announced_gt: Optional[date]
            Filter records where date announced is greater than the supplied date.
        date_announced_gte: Optional[date]
            Filter records where date announced is greater than or equal to the supplied date.
        year_announced: Optional[Union[list[str], Series[str], str]]
            Calendar year in which the entity (e.g., factory, asset, equipment supply contract, or project) was publicly announced. (YYYY)
        date_permitting_completion: Optional[date]
            Full date when the project completed all required permitting or regulatory approvals. Indicates regulatory readiness to proceed to financing or construction. (MM/DD/YYYY)
        date_permitting_completion_lt: Optional[date]
            Filter records where date permitting completion is less than the supplied date.
        date_permitting_completion_lte: Optional[date]
            Filter records where date permitting completion is less than or equal to the supplied date.
        date_permitting_completion_gt: Optional[date]
            Filter records where date permitting completion is greater than the supplied date.
        date_permitting_completion_gte: Optional[date]
            Filter records where date permitting completion is greater than or equal to the supplied date.
        date_financed: Optional[date]
            Full date when the project achieved financial close or secured binding financing commitments. Used to mark the start of execution phase. (MM/DD/YYYY)
        date_financed_lt: Optional[date]
            Filter records where date financed is less than the supplied date.
        date_financed_lte: Optional[date]
            Filter records where date financed is less than or equal to the supplied date.
        date_financed_gt: Optional[date]
            Filter records where date financed is greater than the supplied date.
        date_financed_gte: Optional[date]
            Filter records where date financed is greater than or equal to the supplied date.
        date_construction: Optional[date]
            Full date when construction or physical build-out of the entity (e.g., factory, asset, project) commenced. Typically marks the start of civil works or infrastructure installation. (DD/MM/YYYY)
        date_construction_lt: Optional[date]
            Filter records where date construction is less than the supplied date.
        date_construction_lte: Optional[date]
            Filter records where date construction is less than or equal to the supplied date.
        date_construction_gt: Optional[date]
            Filter records where date construction is greater than the supplied date.
        date_construction_gte: Optional[date]
            Filter records where date construction is greater than or equal to the supplied date.
        date_completed: Optional[date]
            Full date when major construction activities for the project were completed. May precede grid interconnection or commissioning. (MM/DD/YYYY)
        date_completed_lt: Optional[date]
            Filter records where date completed is less than the supplied date.
        date_completed_lte: Optional[date]
            Filter records where date completed is less than or equal to the supplied date.
        date_completed_gt: Optional[date]
            Filter records where date completed is greater than the supplied date.
        date_completed_gte: Optional[date]
            Filter records where date completed is greater than or equal to the supplied date.
        date_online: Optional[date]
            Full date when the project was commissioned and began generating power or delivering product or equipment. Used to confirm the start date for commercial operations.
        date_online_lt: Optional[date]
            Filter records where date online is less than the supplied date.
        date_online_lte: Optional[date]
            Filter records where date online is less than or equal to the supplied date.
        date_online_gt: Optional[date]
            Filter records where date online is greater than the supplied date.
        date_online_gte: Optional[date]
            Filter records where date online is greater than or equal to the supplied date.
        year_online: Optional[Union[list[str], Series[str], str]]
            Calendar year in which the entity (e.g., factory, asset, project) became operational or entered into service. (YYYY)
        date_offline: Optional[date]
            Full date when the entity (e.g., factory, asset, project) ceased operations, was decommissioned, or formally retired. (DD/MM/YYYY)
        date_offline_lt: Optional[date]
            Filter records where date offline is less than the supplied date.
        date_offline_lte: Optional[date]
            Filter records where date offline is less than or equal to the supplied date.
        date_offline_gt: Optional[date]
            Filter records where date offline is greater than the supplied date.
        date_offline_gte: Optional[date]
            Filter records where date offline is greater than or equal to the supplied date.
        year_offline: Optional[Union[list[str], Series[str], str]]
            Calendar year in which the entity (e.g., factory, asset, project) ceased operations, was decommissioned, or formally retired. (YYYY)
        investment_currency: Optional[Union[list[str], Series[str], str]]
            Reference to the official currency associated with the total investment value.
        investment_value: Optional[Union[list[str], Series[str], str]]
            Total investment value associated with the entity, expressed in the designated investment currency. Represents capital expenditure for establishment, procurement, or expansion activities.
        investment_usd_value: Optional[Union[list[str], Series[str], str]]
            Total investment value associated with the entity, expressed in the designated investment currency. Represents capital expenditure for establishment, procurement, or expansion activities.
        capex_support_scheme_name: Optional[Union[list[str], Series[str], str]]
            Name of the capital expenditure (CapEx) support scheme under which the project is funded or incentivized.
        has_capex_support: Optional[Union[list[str], Series[str], str]]
            Binary flag (Yes/No) indicating whether the project receives any capital expenditure (CAPEX) support
        financing_currency: Optional[Union[list[str], Series[str], str]]
            Reference to the official currency associated with the total investment value.
        financing_value: Optional[Union[list[str], Series[str], str]]
            Total financing value associated with the entity, expressed in the designated financing currency. Represents debt-based or repayable capital secured for construction, development, or procurement activities.
        financing_usd_value: Optional[Union[list[str], Series[str], str]]
            Total financing value associated with the entity, expressed in the designated financing currency. Represents debt-based or repayable capital secured for construction, development, or procurement activities.
        financing_provider: Optional[Union[list[str], Series[str], str]]
            Name of the company or financial institution providing financing for the entity (e.g., factory, port, or project). Represents a source of repayable capital such as loans, credit facilities, or structured finance instruments.
        funding_currency: Optional[Union[list[str], Series[str], str]]
            Reference to the official currency associated with the total funding value.
        funding_value: Optional[Union[list[str], Series[str], str]]
            Total funding value associated with the entity, expressed in the designated funding currency. Represents non-repayable capital received through grants, subsidies, or public programs that do not require financial return.
        funding_usd_value: Optional[Union[list[str], Series[str], str]]
            Total funding value associated with the entity, expressed in the designated funding currency. Represents non-repayable capital received through grants, subsidies, or public programs that do not require financial return.
        funding_provider: Optional[Union[list[str], Series[str], str]]
            Name of the organization or agency providing funding for the entity (e.g., factory, port, or project). Represents a source of non-repayable capital such as grants, subsidies, or public incentive programs.
        project_spv_company_name: Optional[Union[list[str], Series[str], str]]
            Name of the Special Purpose Vehicle (SPV) company established specifically for the development, ownership, or operation of the project. SPVs are commonly used for isolating project risks and facilitating financing structures.
        developer: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies responsible for developing the entity (e.g., project, factory, or asset). This field captures the entity that led or coordinated the development process.
        operator: Optional[Union[list[str], Series[str], str]]
            Name of the company responsible for operating the entity (e.g., factory, project, port). This entity oversees day-to-day management, execution, and operational activities.
        epc_contractor: Optional[Union[list[str], Series[str], str]]
            Name of the Engineering, Procurement, and Construction (EPC) contractor responsible for executing the project. This entity oversees turnkey delivery of the infrastructure.
        oand_m_contractor: Optional[Union[list[str], Series[str], str]]
            Name of the company responsible for operations and maintenance (O&M) of the project. This entity manages day-to-day functioning, repairs, and ongoing performance.
        oand_m_contract_start_date: Optional[date]
            Full date when the operations and maintenance contract is scheduled to begin or was initiated. Used to establish the operational responsibility timeline. (MM/DD/YYYY)
        oand_m_contract_start_date_lt: Optional[date]
            Filter records where oand m contract start date is less than the supplied date.
        oand_m_contract_start_date_lte: Optional[date]
            Filter records where oand m contract start date is less than or equal to the supplied date.
        oand_m_contract_start_date_gt: Optional[date]
            Filter records where oand m contract start date is greater than the supplied date.
        oand_m_contract_start_date_gte: Optional[date]
            Filter records where oand m contract start date is greater than or equal to the supplied date.
        oand_m_duration_year: Optional[Union[list[str], Series[str], str]]
            Duration (in years) of the operations and maintenance (O&M) contract.
        oand_m_contract_end_date: Optional[date]
            Full date when the operations and maintenance (O&M) contract is scheduled to end. Calculated by adding the duration in years to the contract start date. (MM/DD/YYYY)
        oand_m_contract_end_date_lt: Optional[date]
            Filter records where oand m contract end date is less than the supplied date.
        oand_m_contract_end_date_lte: Optional[date]
            Filter records where oand m contract end date is less than or equal to the supplied date.
        oand_m_contract_end_date_gt: Optional[date]
            Filter records where oand m contract end date is greater than the supplied date.
        oand_m_contract_end_date_gte: Optional[date]
            Filter records where oand m contract end date is greater than or equal to the supplied date.
        primary_owner: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies designated as the primary owner of the entity (e.g., factory, port, or project). This entity is allocated a share of the associated capacity and typically plays a lead role in development, operation, or strategic control.
        primary_owner_share: Optional[Union[list[str], Series[str], str]]
            Comma-separated numeric values indicating the ownership share (%) allocated to each primary owner of the entity (e.g., factory, port, or project). The order of values must match the order of primary owners listed. Field may be left blank if ownership is equally distributed or unknown.
        other_owner: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies identified as secondary owners or stakeholders in the entity (e.g., factory, port, or project). These entities do not receive any allocation of the associated capacity but may participate in development, financing, or shared control.
        legacy_owner: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies previously designated as owner(s) of the entity (e.g., factory, port, or project). Used to capture historical ownership information no longer active in the current period.
        offtake_name: Optional[Union[list[str], Series[str], str]]
            Name assigned to the offtake contract. Includes distinguishing details to uniquely identify the contract
        created_time: Optional[date]
            Timestamp indicating when the factory record was first created in the system. Important for version tracking, internal audits, and source accountability.
        created_time_lt: Optional[date]
            Filter records where created time is less than the supplied date.
        created_time_lte: Optional[date]
            Filter records where created time is less than or equal to the supplied date.
        created_time_gt: Optional[date]
            Filter records where created time is greater than the supplied date.
        created_time_gte: Optional[date]
            Filter records where created time is greater than or equal to the supplied date.
        modified_time: Optional[date]
            Timestamp of the most recent update made to the factory record. Ensures traceability of changes.
        modified_time_lt: Optional[date]
            Filter records where modified time is less than the supplied date.
        modified_time_lte: Optional[date]
            Filter records where modified time is less than or equal to the supplied date.
        modified_time_gt: Optional[date]
            Filter records where modified time is greater than the supplied date.
        modified_time_gte: Optional[date]
            Filter records where modified time is greater than or equal to the supplied date.
        filter_exp: Optional[str]
            Optional filter expression appended to filters generated from the other arguments.
        page: int
            Page number to retrieve.
        page_size: int
            Maximum number of records to retrieve per page.
        raw: bool
            When True, return the raw requests Response instead of a DataFrame.
        paginate: bool
            When True, retrieve all available pages.

        Returns
        -------
        DataFrame or Response
            A normalized pandas DataFrame, or the raw response when ``raw=True``."""
        filter_params: list[str] = []
        filter_params.append(list_to_filter("projectName", project_name))
        filter_params.append(list_to_filter("projectNameNative", project_name_native))
        filter_params.append(list_to_filter("projectPhase", project_phase))
        filter_params.append(list_to_filter("projectNameFull", project_name_full))
        filter_params.append(list_to_filter("recordID", record_id))
        filter_params.append(list_to_filter("technology", technology))
        filter_params.append(list_to_filter("technologyMajor", technology_major))
        filter_params.append(
            list_to_filter("technologiesPresent", technologies_present)
        )
        filter_params.append(list_to_filter("isHybridProject", is_hybrid_project))
        filter_params.append(list_to_filter("tenderName", tender_name))
        filter_params.append(list_to_filter("isTenderedProject", is_tendered_project))
        filter_params.append(list_to_filter("geography", geography))
        filter_params.append(list_to_filter("isoRtoRegion", iso_rto_region))
        filter_params.append(list_to_filter("regionMinor", region_minor))
        filter_params.append(list_to_filter("regionMajor", region_major))
        filter_params.append(list_to_filter("stateProvince", state_province))
        filter_params.append(list_to_filter("cityCounty", city_county))
        filter_params.append(list_to_filter("latitude", latitude))
        filter_params.append(list_to_filter("longitude", longitude))
        filter_params.append(list_to_filter("projectStatus", project_status))
        filter_params.append(list_to_filter("projectStatusMajor", project_status_major))
        filter_params.append(list_to_filter("projectCapacityUOM", project_capacity_uom))
        filter_params.append(list_to_filter("projectCapacityAC", project_capacity_ac))
        filter_params.append(
            list_to_filter("projectCapacityThermal", project_capacity_thermal)
        )
        filter_params.append(
            list_to_filter("sMRProjectDesignLifeYear", s_mr_project_design_life_year)
        )
        filter_params.append(
            list_to_filter("isConceptualSMRDesign", is_conceptual_smr_design)
        )
        filter_params.append(list_to_filter("sMRDesignName", s_mr_design_name))
        filter_params.append(
            list_to_filter("sMRDesignGeography", s_mr_design_geography)
        )
        filter_params.append(
            list_to_filter("sMRDesignRegionMajor", s_mr_design_region_major)
        )
        filter_params.append(
            list_to_filter("sMRDesignDeveloper", s_mr_design_developer)
        )
        filter_params.append(list_to_filter("sMRDesignStatus", s_mr_design_status))
        filter_params.append(
            list_to_filter(
                "sMRDesignStandardCapacityMW", s_mr_design_standard_capacity_mw
            )
        )
        filter_params.append(
            list_to_filter("sMRDesignTechnology", s_mr_design_technology)
        )
        filter_params.append(
            list_to_filter("sMRDesignCirculation", s_mr_design_circulation)
        )
        filter_params.append(list_to_filter("sMRDesignCoolant", s_mr_design_coolant))
        filter_params.append(
            list_to_filter("sMRDesignCoolantDetails", s_mr_design_coolant_details)
        )
        filter_params.append(
            list_to_filter("sMRDesignModerator", s_mr_design_moderator)
        )
        filter_params.append(list_to_filter("sMRDesignFuelType", s_mr_design_fuel_type))
        filter_params.append(
            list_to_filter(
                "sMRDesignRefuelingCycleMinDays", s_mr_design_refueling_cycle_min_days
            )
        )
        filter_params.append(
            list_to_filter(
                "sMRDesignRefuelingCycleMaxDays", s_mr_design_refueling_cycle_max_days
            )
        )
        filter_params.append(
            list_to_filter(
                "sMRProjectApplicationSector", s_mr_project_application_sector
            )
        )
        filter_params.append(
            list_to_filter(
                "sMRProjectApplicationDetail", s_mr_project_application_detail
            )
        )
        filter_params.append(list_to_filter("dateAnnounced", date_announced))
        if date_announced_lt is not None:
            filter_params.append(f'dateAnnounced < "{date_announced_lt}"')
        if date_announced_lte is not None:
            filter_params.append(f'dateAnnounced <= "{date_announced_lte}"')
        if date_announced_gt is not None:
            filter_params.append(f'dateAnnounced > "{date_announced_gt}"')
        if date_announced_gte is not None:
            filter_params.append(f'dateAnnounced >= "{date_announced_gte}"')
        filter_params.append(list_to_filter("yearAnnounced", year_announced))
        filter_params.append(
            list_to_filter("datePermittingCompletion", date_permitting_completion)
        )
        if date_permitting_completion_lt is not None:
            filter_params.append(
                f'datePermittingCompletion < "{date_permitting_completion_lt}"'
            )
        if date_permitting_completion_lte is not None:
            filter_params.append(
                f'datePermittingCompletion <= "{date_permitting_completion_lte}"'
            )
        if date_permitting_completion_gt is not None:
            filter_params.append(
                f'datePermittingCompletion > "{date_permitting_completion_gt}"'
            )
        if date_permitting_completion_gte is not None:
            filter_params.append(
                f'datePermittingCompletion >= "{date_permitting_completion_gte}"'
            )
        filter_params.append(list_to_filter("dateFinanced", date_financed))
        if date_financed_lt is not None:
            filter_params.append(f'dateFinanced < "{date_financed_lt}"')
        if date_financed_lte is not None:
            filter_params.append(f'dateFinanced <= "{date_financed_lte}"')
        if date_financed_gt is not None:
            filter_params.append(f'dateFinanced > "{date_financed_gt}"')
        if date_financed_gte is not None:
            filter_params.append(f'dateFinanced >= "{date_financed_gte}"')
        filter_params.append(list_to_filter("dateConstruction", date_construction))
        if date_construction_lt is not None:
            filter_params.append(f'dateConstruction < "{date_construction_lt}"')
        if date_construction_lte is not None:
            filter_params.append(f'dateConstruction <= "{date_construction_lte}"')
        if date_construction_gt is not None:
            filter_params.append(f'dateConstruction > "{date_construction_gt}"')
        if date_construction_gte is not None:
            filter_params.append(f'dateConstruction >= "{date_construction_gte}"')
        filter_params.append(list_to_filter("dateCompleted", date_completed))
        if date_completed_lt is not None:
            filter_params.append(f'dateCompleted < "{date_completed_lt}"')
        if date_completed_lte is not None:
            filter_params.append(f'dateCompleted <= "{date_completed_lte}"')
        if date_completed_gt is not None:
            filter_params.append(f'dateCompleted > "{date_completed_gt}"')
        if date_completed_gte is not None:
            filter_params.append(f'dateCompleted >= "{date_completed_gte}"')
        filter_params.append(list_to_filter("dateOnline", date_online))
        if date_online_lt is not None:
            filter_params.append(f'dateOnline < "{date_online_lt}"')
        if date_online_lte is not None:
            filter_params.append(f'dateOnline <= "{date_online_lte}"')
        if date_online_gt is not None:
            filter_params.append(f'dateOnline > "{date_online_gt}"')
        if date_online_gte is not None:
            filter_params.append(f'dateOnline >= "{date_online_gte}"')
        filter_params.append(list_to_filter("yearOnline", year_online))
        filter_params.append(list_to_filter("dateOffline", date_offline))
        if date_offline_lt is not None:
            filter_params.append(f'dateOffline < "{date_offline_lt}"')
        if date_offline_lte is not None:
            filter_params.append(f'dateOffline <= "{date_offline_lte}"')
        if date_offline_gt is not None:
            filter_params.append(f'dateOffline > "{date_offline_gt}"')
        if date_offline_gte is not None:
            filter_params.append(f'dateOffline >= "{date_offline_gte}"')
        filter_params.append(list_to_filter("yearOffline", year_offline))
        filter_params.append(list_to_filter("investmentCurrency", investment_currency))
        filter_params.append(list_to_filter("investmentValue", investment_value))
        filter_params.append(list_to_filter("investmentUSDValue", investment_usd_value))
        filter_params.append(
            list_to_filter("capexSupportSchemeName", capex_support_scheme_name)
        )
        filter_params.append(list_to_filter("hasCapexSupport", has_capex_support))
        filter_params.append(list_to_filter("financingCurrency", financing_currency))
        filter_params.append(list_to_filter("financingValue", financing_value))
        filter_params.append(list_to_filter("financingUSDValue", financing_usd_value))
        filter_params.append(list_to_filter("financingProvider", financing_provider))
        filter_params.append(list_to_filter("fundingCurrency", funding_currency))
        filter_params.append(list_to_filter("fundingValue", funding_value))
        filter_params.append(list_to_filter("fundingUSDValue", funding_usd_value))
        filter_params.append(list_to_filter("fundingProvider", funding_provider))
        filter_params.append(
            list_to_filter("projectSPVCompanyName", project_spv_company_name)
        )
        filter_params.append(list_to_filter("developer", developer))
        filter_params.append(list_to_filter("operator", operator))
        filter_params.append(list_to_filter("epcContractor", epc_contractor))
        filter_params.append(list_to_filter("oandMContractor", oand_m_contractor))
        filter_params.append(
            list_to_filter("oandMContractStartDate", oand_m_contract_start_date)
        )
        if oand_m_contract_start_date_lt is not None:
            filter_params.append(
                f'oandMContractStartDate < "{oand_m_contract_start_date_lt}"'
            )
        if oand_m_contract_start_date_lte is not None:
            filter_params.append(
                f'oandMContractStartDate <= "{oand_m_contract_start_date_lte}"'
            )
        if oand_m_contract_start_date_gt is not None:
            filter_params.append(
                f'oandMContractStartDate > "{oand_m_contract_start_date_gt}"'
            )
        if oand_m_contract_start_date_gte is not None:
            filter_params.append(
                f'oandMContractStartDate >= "{oand_m_contract_start_date_gte}"'
            )
        filter_params.append(list_to_filter("oandMDurationYear", oand_m_duration_year))
        filter_params.append(
            list_to_filter("oandMContractEndDate", oand_m_contract_end_date)
        )
        if oand_m_contract_end_date_lt is not None:
            filter_params.append(
                f'oandMContractEndDate < "{oand_m_contract_end_date_lt}"'
            )
        if oand_m_contract_end_date_lte is not None:
            filter_params.append(
                f'oandMContractEndDate <= "{oand_m_contract_end_date_lte}"'
            )
        if oand_m_contract_end_date_gt is not None:
            filter_params.append(
                f'oandMContractEndDate > "{oand_m_contract_end_date_gt}"'
            )
        if oand_m_contract_end_date_gte is not None:
            filter_params.append(
                f'oandMContractEndDate >= "{oand_m_contract_end_date_gte}"'
            )
        filter_params.append(list_to_filter("primaryOwner", primary_owner))
        filter_params.append(list_to_filter("primaryOwnerShare", primary_owner_share))
        filter_params.append(list_to_filter("otherOwner", other_owner))
        filter_params.append(list_to_filter("legacyOwner", legacy_owner))
        filter_params.append(list_to_filter("offtakeName", offtake_name))
        filter_params.append(list_to_filter("createdTime", created_time))
        if created_time_lt is not None:
            filter_params.append(f'createdTime < "{created_time_lt}"')
        if created_time_lte is not None:
            filter_params.append(f'createdTime <= "{created_time_lte}"')
        if created_time_gt is not None:
            filter_params.append(f'createdTime > "{created_time_gt}"')
        if created_time_gte is not None:
            filter_params.append(f'createdTime >= "{created_time_gte}"')
        filter_params.append(list_to_filter("modifiedTime", modified_time))
        if modified_time_lt is not None:
            filter_params.append(f'modifiedTime < "{modified_time_lt}"')
        if modified_time_lte is not None:
            filter_params.append(f'modifiedTime <= "{modified_time_lte}"')
        if modified_time_gt is not None:
            filter_params.append(f'modifiedTime > "{modified_time_gt}"')
        if modified_time_gte is not None:
            filter_params.append(f'modifiedTime >= "{modified_time_gte}"')
        filter_params = [fp for fp in filter_params if fp != ""]
        if filter_exp is None:
            filter_exp = " AND ".join(filter_params)
        elif filter_params:
            filter_exp = " AND ".join(filter_params) + " AND (" + filter_exp + ")"
        params = {"page": page, "pageSize": page_size, "filter": filter_exp}
        return get_data(
            path="analytics/cet/projects/v1/smr",
            params=params,
            df_fn=self._convert_to_df,
            raw=raw,
            paginate=paginate,
        )

    def get_csp(
        self,
        *,
        project_name: Optional[Union[list[str], Series[str], str]] = None,
        project_name_native: Optional[Union[list[str], Series[str], str]] = None,
        project_phase: Optional[Union[list[str], Series[str], str]] = None,
        project_name_full: Optional[Union[list[str], Series[str], str]] = None,
        record_id: Optional[Union[list[str], Series[str], str]] = None,
        technology: Optional[Union[list[str], Series[str], str]] = None,
        technology_major: Optional[Union[list[str], Series[str], str]] = None,
        technologies_present: Optional[Union[list[str], Series[str], str]] = None,
        is_hybrid_project: Optional[Union[list[str], Series[str], str]] = None,
        tender_name: Optional[Union[list[str], Series[str], str]] = None,
        is_tendered_project: Optional[Union[list[str], Series[str], str]] = None,
        geography: Optional[Union[list[str], Series[str], str]] = None,
        iso_rto_region: Optional[Union[list[str], Series[str], str]] = None,
        region_minor: Optional[Union[list[str], Series[str], str]] = None,
        region_major: Optional[Union[list[str], Series[str], str]] = None,
        state_province: Optional[Union[list[str], Series[str], str]] = None,
        city_county: Optional[Union[list[str], Series[str], str]] = None,
        latitude: Optional[Union[list[str], Series[str], str]] = None,
        longitude: Optional[Union[list[str], Series[str], str]] = None,
        project_status: Optional[Union[list[str], Series[str], str]] = None,
        project_status_major: Optional[Union[list[str], Series[str], str]] = None,
        project_capacity_uom: Optional[Union[list[str], Series[str], str]] = None,
        project_capacity_ac: Optional[Union[list[str], Series[str], str]] = None,
        date_announced: Optional[date] = None,
        date_announced_lt: Optional[date] = None,
        date_announced_lte: Optional[date] = None,
        date_announced_gt: Optional[date] = None,
        date_announced_gte: Optional[date] = None,
        year_announced: Optional[Union[list[str], Series[str], str]] = None,
        date_permitting_completion: Optional[date] = None,
        date_permitting_completion_lt: Optional[date] = None,
        date_permitting_completion_lte: Optional[date] = None,
        date_permitting_completion_gt: Optional[date] = None,
        date_permitting_completion_gte: Optional[date] = None,
        date_financed: Optional[date] = None,
        date_financed_lt: Optional[date] = None,
        date_financed_lte: Optional[date] = None,
        date_financed_gt: Optional[date] = None,
        date_financed_gte: Optional[date] = None,
        date_construction: Optional[date] = None,
        date_construction_lt: Optional[date] = None,
        date_construction_lte: Optional[date] = None,
        date_construction_gt: Optional[date] = None,
        date_construction_gte: Optional[date] = None,
        date_completed: Optional[date] = None,
        date_completed_lt: Optional[date] = None,
        date_completed_lte: Optional[date] = None,
        date_completed_gt: Optional[date] = None,
        date_completed_gte: Optional[date] = None,
        date_online: Optional[date] = None,
        date_online_lt: Optional[date] = None,
        date_online_lte: Optional[date] = None,
        date_online_gt: Optional[date] = None,
        date_online_gte: Optional[date] = None,
        year_online: Optional[Union[list[str], Series[str], str]] = None,
        date_offline: Optional[date] = None,
        date_offline_lt: Optional[date] = None,
        date_offline_lte: Optional[date] = None,
        date_offline_gt: Optional[date] = None,
        date_offline_gte: Optional[date] = None,
        year_offline: Optional[Union[list[str], Series[str], str]] = None,
        c_sp_project_application: Optional[Union[list[str], Series[str], str]] = None,
        c_sp_project_receiver_outlet_temperature_celsius: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        c_sp_project_site_area_sq_km: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        c_sp_project_collector_field_size_sq_km: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        c_sp_project_cooling_system: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        c_sp_project_thermodynamic_cycle: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        c_sp_project_heat_transfer_fluid_type: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        c_sp_project_primary_technology: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        c_sp_project_sub_technology: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        c_sp_project_core_technology_supplier: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        c_sp_project_primary_energy_type: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        c_sp_project_solar_resource: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        c_sp_project_csp_multiple: Optional[Union[list[str], Series[str], str]] = None,
        c_sp_project_expected_generation_m_wh: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        c_sp_project_estimated_capacity_factor: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        investment_currency: Optional[Union[list[str], Series[str], str]] = None,
        investment_value: Optional[Union[list[str], Series[str], str]] = None,
        investment_usd_value: Optional[Union[list[str], Series[str], str]] = None,
        capex_support_scheme_name: Optional[Union[list[str], Series[str], str]] = None,
        has_capex_support: Optional[Union[list[str], Series[str], str]] = None,
        financing_currency: Optional[Union[list[str], Series[str], str]] = None,
        financing_value: Optional[Union[list[str], Series[str], str]] = None,
        financing_usd_value: Optional[Union[list[str], Series[str], str]] = None,
        financing_provider: Optional[Union[list[str], Series[str], str]] = None,
        funding_currency: Optional[Union[list[str], Series[str], str]] = None,
        funding_value: Optional[Union[list[str], Series[str], str]] = None,
        funding_usd_value: Optional[Union[list[str], Series[str], str]] = None,
        funding_provider: Optional[Union[list[str], Series[str], str]] = None,
        project_spv_company_name: Optional[Union[list[str], Series[str], str]] = None,
        developer: Optional[Union[list[str], Series[str], str]] = None,
        operator: Optional[Union[list[str], Series[str], str]] = None,
        epc_contractor: Optional[Union[list[str], Series[str], str]] = None,
        oand_m_contractor: Optional[Union[list[str], Series[str], str]] = None,
        oand_m_contract_start_date: Optional[date] = None,
        oand_m_contract_start_date_lt: Optional[date] = None,
        oand_m_contract_start_date_lte: Optional[date] = None,
        oand_m_contract_start_date_gt: Optional[date] = None,
        oand_m_contract_start_date_gte: Optional[date] = None,
        oand_m_duration_year: Optional[Union[list[str], Series[str], str]] = None,
        oand_m_contract_end_date: Optional[date] = None,
        oand_m_contract_end_date_lt: Optional[date] = None,
        oand_m_contract_end_date_lte: Optional[date] = None,
        oand_m_contract_end_date_gt: Optional[date] = None,
        oand_m_contract_end_date_gte: Optional[date] = None,
        primary_owner: Optional[Union[list[str], Series[str], str]] = None,
        primary_owner_share: Optional[Union[list[str], Series[str], str]] = None,
        other_owner: Optional[Union[list[str], Series[str], str]] = None,
        legacy_owner: Optional[Union[list[str], Series[str], str]] = None,
        offtake_name: Optional[Union[list[str], Series[str], str]] = None,
        c_sp_project_control_system_supplier: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        c_sp_project_designer: Optional[Union[list[str], Series[str], str]] = None,
        c_sp_project_heat_transfer_fluid_supplier: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        c_sp_project_receiver_supplier: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        c_sp_project_heliostat_engineer: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        c_sp_project_mirror_supplier: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        c_sp_project_heliostat_supplier: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        c_sp_project_turbine_supplier: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        c_sp_project_balance_of_plant_supplier: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        created_time: Optional[date] = None,
        created_time_lt: Optional[date] = None,
        created_time_lte: Optional[date] = None,
        created_time_gt: Optional[date] = None,
        created_time_gte: Optional[date] = None,
        modified_time: Optional[date] = None,
        modified_time_lt: Optional[date] = None,
        modified_time_lte: Optional[date] = None,
        modified_time_gt: Optional[date] = None,
        modified_time_gte: Optional[date] = None,
        filter_exp: Optional[str] = None,
        page: int = 1,
        page_size: int = 5000,
        raw: bool = False,
        paginate: bool = False,
    ) -> Union[DataFrame, Response]:
        """Get data from the csp dataset (Concentrated Solar Power Projects).

        Table of key data points relating to concentrated solar power plants, including information on location, capacity, stakeholders, technology, status and more.

        Parameters
        ----------
        project_name: Optional[Union[list[str], Series[str], str]]
            Official or publicly known name of the project. Used for project-level tracking and correlation with asset databases.
        project_name_native: Optional[Union[list[str], Series[str], str]]
            Native or local-language version of the project name, if applicable. Supports regional context and enhances recognition in non-English-speaking markets.
        project_phase: Optional[Union[list[str], Series[str], str]]
            Indicates the specific stage or phase of the project’s development, such as Phase 1, Phase 2, Pilot, or Expansion. For instance it helps differentiate between multiple phases within a single wind farm or cluster.
        project_name_full: Optional[Union[list[str], Series[str], str]]
            Extended full name of the project created by amalgamating the project name with the project phase.
        record_id: Optional[Union[list[str], Series[str], str]]
            A unique alphanumeric identifier assigned to each record using internal naming conventions. The format ensures consistency, deduplication, and cross-system integration. Each ID includes a team/source prefix (e.g., CET), a technology tag (e.g., ESS, WIND, PV), a concept label indicating asset type (e.g., PROJ for project, FAC for factory), and a sequential numeric code (e.g., CETPROJSMR8, CETESSFAC1194)
        technology: Optional[Union[list[str], Series[str], str]]
            The primary energy generation, storage, transmission, or conversion technology associated with the asset or facility.
        technology_major: Optional[Union[list[str], Series[str], str]]
            The top-level category representing the hierarchical parent of the specific technology. It provides a generalized classification of the asset's function within the energy system (e.g., power generation, energy storage, hydrogen production)
        technologies_present: Optional[Union[list[str], Series[str], str]]
            Field listing all technologies deployed within the hybrid project (e.g., Wind, Solar, Energy Storage, Hydrogen). Enables multi-technology tracking and categorization.
        is_hybrid_project: Optional[Union[list[str], Series[str], str]]
            Binary flag (Yes/No) indicating whether the project integrates multiple technologies (e.g., wind-solar hybrid, wind-storage hybrid). Used to identify hybridization in project architecture.
        tender_name: Optional[Union[list[str], Series[str], str]]
            Name of the tender associated with the project.
        is_tendered_project: Optional[Union[list[str], Series[str], str]]
            Indicator of whether the project has gone through a formal tendering process.
        geography: Optional[Union[list[str], Series[str], str]]
            Official S&P Global Ontology classification for geography and regions
        iso_rto_region: Optional[Union[list[str], Series[str], str]]
            Indicates the Independent System Operator (ISO) or Regional Transmission Organization (RTO) jurisdiction the project falls under. Primarily used for U.S.-based projects to classify grid connectivity zones such as PJM, ERCOT, MISO, CAISO, etc. Enables transmission-level segmentation and regulatory analysis.
        region_minor: Optional[Union[list[str], Series[str], str]]
            Subregional grouping derived from Geography to enable structured aggregation and analysis. Examples: Southeast Asia, Central Europe, East Africa.
        region_major: Optional[Union[list[str], Series[str], str]]
            High-level macro-region associated with the Geography, used for global rollups and strategic segmentation. Examples: Asia Pacific, Europe, Middle East & Africa, Americas.
        state_province: Optional[Union[list[str], Series[str], str]]
            Name of the state, province, or equivalent first-level administrative division associated with the geography.
        city_county: Optional[Union[list[str], Series[str], str]]
            Name of the city, municipality, or county where the entity (e.g., factory, plant, project site) is located.
        latitude: Optional[Union[list[str], Series[str], str]]
            Latitude coordinate of the asset location, stored in decimal format.
        longitude: Optional[Union[list[str], Series[str], str]]
            Longitude coordinate of the factory location, stored in decimal format.
        project_status: Optional[Union[list[str], Series[str], str]]
            Granular lifecycle status of the project based on public disclosures or internal tracking. Values reflect specific development stages such as “Announced,” “Permitted,” “Under Construction,” “Operational,” or “Decommissioned.” Serves as the base for categorization into broader lifecycle groups.
        project_status_major: Optional[Union[list[str], Series[str], str]]
            Standardized parent category that groups granular project statuses into broader lifecycle stages such as “Planned,” “Construction,” “Operating,” or “Retired.” Used for simplified filtering and high-level comparison across technologies and geographies.
        project_capacity_uom: Optional[Union[list[str], Series[str], str]]
            Reference to the official S&P Global Ontology unit of measure (e.g., megawatts, metric tons).
        project_capacity_ac: Optional[Union[list[str], Series[str], str]]
            Total installed or planned project capacity measured in megawatts (MW), using the alternating current (AC) rating. This field reflects the grid-facing capacity and is used including in interconnection planning, and capacity market analysis.
        date_announced: Optional[date]
            Full date when the entity (e.g., factory, asset, equipment supply contract, or project) was publicly announced or disclosed by a stakeholder. (DD/MM/YYYY)
        date_announced_lt: Optional[date]
            Filter records where date announced is less than the supplied date.
        date_announced_lte: Optional[date]
            Filter records where date announced is less than or equal to the supplied date.
        date_announced_gt: Optional[date]
            Filter records where date announced is greater than the supplied date.
        date_announced_gte: Optional[date]
            Filter records where date announced is greater than or equal to the supplied date.
        year_announced: Optional[Union[list[str], Series[str], str]]
            Calendar year in which the entity (e.g., factory, asset, equipment supply contract, or project) was publicly announced. (YYYY)
        date_permitting_completion: Optional[date]
            Full date when the project completed all required permitting or regulatory approvals. Indicates regulatory readiness to proceed to financing or construction. (MM/DD/YYYY)
        date_permitting_completion_lt: Optional[date]
            Filter records where date permitting completion is less than the supplied date.
        date_permitting_completion_lte: Optional[date]
            Filter records where date permitting completion is less than or equal to the supplied date.
        date_permitting_completion_gt: Optional[date]
            Filter records where date permitting completion is greater than the supplied date.
        date_permitting_completion_gte: Optional[date]
            Filter records where date permitting completion is greater than or equal to the supplied date.
        date_financed: Optional[date]
            Full date when the project achieved financial close or secured binding financing commitments. Used to mark the start of execution phase. (MM/DD/YYYY)
        date_financed_lt: Optional[date]
            Filter records where date financed is less than the supplied date.
        date_financed_lte: Optional[date]
            Filter records where date financed is less than or equal to the supplied date.
        date_financed_gt: Optional[date]
            Filter records where date financed is greater than the supplied date.
        date_financed_gte: Optional[date]
            Filter records where date financed is greater than or equal to the supplied date.
        date_construction: Optional[date]
            Full date when construction or physical build-out of the entity (e.g., factory, asset, project) commenced. Typically marks the start of civil works or infrastructure installation. (DD/MM/YYYY)
        date_construction_lt: Optional[date]
            Filter records where date construction is less than the supplied date.
        date_construction_lte: Optional[date]
            Filter records where date construction is less than or equal to the supplied date.
        date_construction_gt: Optional[date]
            Filter records where date construction is greater than the supplied date.
        date_construction_gte: Optional[date]
            Filter records where date construction is greater than or equal to the supplied date.
        date_completed: Optional[date]
            Full date when major construction activities for the project were completed. May precede grid interconnection or commissioning. (MM/DD/YYYY)
        date_completed_lt: Optional[date]
            Filter records where date completed is less than the supplied date.
        date_completed_lte: Optional[date]
            Filter records where date completed is less than or equal to the supplied date.
        date_completed_gt: Optional[date]
            Filter records where date completed is greater than the supplied date.
        date_completed_gte: Optional[date]
            Filter records where date completed is greater than or equal to the supplied date.
        date_online: Optional[date]
            Full date when the project was commissioned and began generating power or delivering product or equipment. Used to confirm the start date for commercial operations.
        date_online_lt: Optional[date]
            Filter records where date online is less than the supplied date.
        date_online_lte: Optional[date]
            Filter records where date online is less than or equal to the supplied date.
        date_online_gt: Optional[date]
            Filter records where date online is greater than the supplied date.
        date_online_gte: Optional[date]
            Filter records where date online is greater than or equal to the supplied date.
        year_online: Optional[Union[list[str], Series[str], str]]
            Calendar year in which the entity (e.g., factory, asset, project) became operational or entered into service. (YYYY)
        date_offline: Optional[date]
            Full date when the entity (e.g., factory, asset, project) ceased operations, was decommissioned, or formally retired. (DD/MM/YYYY)
        date_offline_lt: Optional[date]
            Filter records where date offline is less than the supplied date.
        date_offline_lte: Optional[date]
            Filter records where date offline is less than or equal to the supplied date.
        date_offline_gt: Optional[date]
            Filter records where date offline is greater than the supplied date.
        date_offline_gte: Optional[date]
            Filter records where date offline is greater than or equal to the supplied date.
        year_offline: Optional[Union[list[str], Series[str], str]]
            Calendar year in which the entity (e.g., factory, asset, project) ceased operations, was decommissioned, or formally retired. (YYYY)
        c_sp_project_application: Optional[Union[list[str], Series[str], str]]
            Specifies the primary application or integration use case for the CSP project. Covers electricity generation, thermal applications, and hybrid configurations with other technologies or sectors.
        c_sp_project_receiver_outlet_temperature_celsius: Optional[Union[list[str], Series[str], str]]
            Temperature of the heat transfer fluid at the receiver outlet (in degrees Celsius)
        c_sp_project_site_area_sq_km: Optional[Union[list[str], Series[str], str]]
            Total area covered by a CSP plant
        c_sp_project_collector_field_size_sq_km: Optional[Union[list[str], Series[str], str]]
            Size of the collector field (in square kilometers) for CSP plants
        c_sp_project_cooling_system: Optional[Union[list[str], Series[str], str]]
            The cooling system type of the power generation block of a CSP plant (e.g. wet, dry)
        c_sp_project_thermodynamic_cycle: Optional[Union[list[str], Series[str], str]]
            Multi-select for the thermodynamic cycle of the power generation block of a CSP plant (e.g. Steam Rankine, Organic Rankine, sCO2 Bryton,…)
        c_sp_project_heat_transfer_fluid_type: Optional[Union[list[str], Series[str], str]]
            Multi-select field for the type of heat transfer medium used in a CSP plant (e.g. water, thermal oils, salts, …)
        c_sp_project_primary_technology: Optional[Union[list[str], Series[str], str]]
            Multi-select field for the primary CSP technology (e.g. Parabolic Trough, Tower and Heliostat, Linear Fresnel, Dish,…)
        c_sp_project_sub_technology: Optional[Union[list[str], Series[str], str]]
            Sub technology used in a CSP plant, providing clarification or disambiguation for the Primary technology, if required
        c_sp_project_core_technology_supplier: Optional[Union[list[str], Series[str], str]]
            The supplier responsible for the core technology and overall system design used in the Concentrated Solar Power (CSP) project.
        c_sp_project_primary_energy_type: Optional[Union[list[str], Series[str], str]]
            Primary energy source for a CSP plant. In most cases this is CSP, but for certain projects such as Integrated Solar Combined Cycle (ISCC) plants this could be another fuel type such as natural gas or biogas
        c_sp_project_solar_resource: Optional[Union[list[str], Series[str], str]]
            Solar resource for a CSP plant, measured in Direct Normal Irradiance (DNI)
        c_sp_project_csp_multiple: Optional[Union[list[str], Series[str], str]]
            Ratio of the capacity of the solar collector field to the capacity of the turbine of the CSP plant
        c_sp_project_expected_generation_m_wh: Optional[Union[list[str], Series[str], str]]
            Expected annual generation at commissioning for a CSP plant
        c_sp_project_estimated_capacity_factor: Optional[Union[list[str], Series[str], str]]
            Estimated capacity factor at commissioning for a CSP plant
        investment_currency: Optional[Union[list[str], Series[str], str]]
            Reference to the official currency associated with the total investment value.
        investment_value: Optional[Union[list[str], Series[str], str]]
            Total investment value associated with the entity, expressed in the designated investment currency. Represents capital expenditure for establishment, procurement, or expansion activities.
        investment_usd_value: Optional[Union[list[str], Series[str], str]]
            Total investment value associated with the entity, expressed in the designated investment currency. Represents capital expenditure for establishment, procurement, or expansion activities.
        capex_support_scheme_name: Optional[Union[list[str], Series[str], str]]
            Name of the capital expenditure (CapEx) support scheme under which the project is funded or incentivized.
        has_capex_support: Optional[Union[list[str], Series[str], str]]
            Binary flag (Yes/No) indicating whether the project receives any capital expenditure (CAPEX) support
        financing_currency: Optional[Union[list[str], Series[str], str]]
            Reference to the official currency associated with the total investment value.
        financing_value: Optional[Union[list[str], Series[str], str]]
            Total financing value associated with the entity, expressed in the designated financing currency. Represents debt-based or repayable capital secured for construction, development, or procurement activities.
        financing_usd_value: Optional[Union[list[str], Series[str], str]]
            Total financing value associated with the entity, expressed in the designated financing currency. Represents debt-based or repayable capital secured for construction, development, or procurement activities.
        financing_provider: Optional[Union[list[str], Series[str], str]]
            Name of the company or financial institution providing financing for the entity (e.g., factory, port, or project). Represents a source of repayable capital such as loans, credit facilities, or structured finance instruments.
        funding_currency: Optional[Union[list[str], Series[str], str]]
            Reference to the official currency associated with the total funding value.
        funding_value: Optional[Union[list[str], Series[str], str]]
            Total funding value associated with the entity, expressed in the designated funding currency. Represents non-repayable capital received through grants, subsidies, or public programs that do not require financial return.
        funding_usd_value: Optional[Union[list[str], Series[str], str]]
            Total funding value associated with the entity, expressed in the designated funding currency. Represents non-repayable capital received through grants, subsidies, or public programs that do not require financial return.
        funding_provider: Optional[Union[list[str], Series[str], str]]
            Name of the organization or agency providing funding for the entity (e.g., factory, port, or project). Represents a source of non-repayable capital such as grants, subsidies, or public incentive programs.
        project_spv_company_name: Optional[Union[list[str], Series[str], str]]
            Name of the Special Purpose Vehicle (SPV) company established specifically for the development, ownership, or operation of the project. SPVs are commonly used for isolating project risks and facilitating financing structures.
        developer: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies responsible for developing the entity (e.g., project, factory, or asset). This field captures the entity that led or coordinated the development process.
        operator: Optional[Union[list[str], Series[str], str]]
            Name of the company responsible for operating the entity (e.g., factory, project, port). This entity oversees day-to-day management, execution, and operational activities.
        epc_contractor: Optional[Union[list[str], Series[str], str]]
            Name of the Engineering, Procurement, and Construction (EPC) contractor responsible for executing the project. This entity oversees turnkey delivery of the infrastructure.
        oand_m_contractor: Optional[Union[list[str], Series[str], str]]
            Name of the company responsible for operations and maintenance (O&M) of the project. This entity manages day-to-day functioning, repairs, and ongoing performance.
        oand_m_contract_start_date: Optional[date]
            Full date when the operations and maintenance contract is scheduled to begin or was initiated. Used to establish the operational responsibility timeline. (MM/DD/YYYY)
        oand_m_contract_start_date_lt: Optional[date]
            Filter records where oand m contract start date is less than the supplied date.
        oand_m_contract_start_date_lte: Optional[date]
            Filter records where oand m contract start date is less than or equal to the supplied date.
        oand_m_contract_start_date_gt: Optional[date]
            Filter records where oand m contract start date is greater than the supplied date.
        oand_m_contract_start_date_gte: Optional[date]
            Filter records where oand m contract start date is greater than or equal to the supplied date.
        oand_m_duration_year: Optional[Union[list[str], Series[str], str]]
            Duration (in years) of the operations and maintenance (O&M) contract.
        oand_m_contract_end_date: Optional[date]
            Full date when the operations and maintenance (O&M) contract is scheduled to end. Calculated by adding the duration in years to the contract start date. (MM/DD/YYYY)
        oand_m_contract_end_date_lt: Optional[date]
            Filter records where oand m contract end date is less than the supplied date.
        oand_m_contract_end_date_lte: Optional[date]
            Filter records where oand m contract end date is less than or equal to the supplied date.
        oand_m_contract_end_date_gt: Optional[date]
            Filter records where oand m contract end date is greater than the supplied date.
        oand_m_contract_end_date_gte: Optional[date]
            Filter records where oand m contract end date is greater than or equal to the supplied date.
        primary_owner: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies designated as the primary owner of the entity (e.g., factory, port, or project). This entity is allocated a share of the associated capacity and typically plays a lead role in development, operation, or strategic control.
        primary_owner_share: Optional[Union[list[str], Series[str], str]]
            Comma-separated numeric values indicating the ownership share (%) allocated to each primary owner of the entity (e.g., factory, port, or project). The order of values must match the order of primary owners listed. Field may be left blank if ownership is equally distributed or unknown.
        other_owner: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies identified as secondary owners or stakeholders in the entity (e.g., factory, port, or project). These entities do not receive any allocation of the associated capacity but may participate in development, financing, or shared control.
        legacy_owner: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies previously designated as owner(s) of the entity (e.g., factory, port, or project). Used to capture historical ownership information no longer active in the current period.
        offtake_name: Optional[Union[list[str], Series[str], str]]
            Name assigned to the offtake contract. Includes distinguishing details to uniquely identify the contract
        c_sp_project_control_system_supplier: Optional[Union[list[str], Series[str], str]]
            The supplier responsible for the control system in the Concentrated Solar Power (CSP) project. The control system is crucial for monitoring and managing the operation of the CSP facility to ensure optimal performance and safety.
        c_sp_project_designer: Optional[Union[list[str], Series[str], str]]
            Name of the company providing system design services for a CSP plant
        c_sp_project_heat_transfer_fluid_supplier: Optional[Union[list[str], Series[str], str]]
            Name of the company supplying the heat transfer fluid for a CSP plant
        c_sp_project_receiver_supplier: Optional[Union[list[str], Series[str], str]]
            Name of the company supplying the receiver of a CSP plant
        c_sp_project_heliostat_engineer: Optional[Union[list[str], Series[str], str]]
            Name of the company providing heliostat engineering services for a CSP plant
        c_sp_project_mirror_supplier: Optional[Union[list[str], Series[str], str]]
            Name of the company supplying mirrors for a CSP plant
        c_sp_project_heliostat_supplier: Optional[Union[list[str], Series[str], str]]
            Name of the company supplying Heliostats for a CSP plant
        c_sp_project_turbine_supplier: Optional[Union[list[str], Series[str], str]]
            Name of the company supplying the steam turbine for a CSP plant
        c_sp_project_balance_of_plant_supplier: Optional[Union[list[str], Series[str], str]]
            The supplier responsible for the balance of plant (BoP) components in the Concentrated Solar Power (CSP) project. The BoP includes all supporting infrastructure and systems necessary for the operation of the solar power facility, excluding the solar receivers themselves.
        created_time: Optional[date]
            Timestamp indicating when the factory record was first created in the system. Important for version tracking, internal audits, and source accountability.
        created_time_lt: Optional[date]
            Filter records where created time is less than the supplied date.
        created_time_lte: Optional[date]
            Filter records where created time is less than or equal to the supplied date.
        created_time_gt: Optional[date]
            Filter records where created time is greater than the supplied date.
        created_time_gte: Optional[date]
            Filter records where created time is greater than or equal to the supplied date.
        modified_time: Optional[date]
            Timestamp of the most recent update made to the factory record. Ensures traceability of changes.
        modified_time_lt: Optional[date]
            Filter records where modified time is less than the supplied date.
        modified_time_lte: Optional[date]
            Filter records where modified time is less than or equal to the supplied date.
        modified_time_gt: Optional[date]
            Filter records where modified time is greater than the supplied date.
        modified_time_gte: Optional[date]
            Filter records where modified time is greater than or equal to the supplied date.
        filter_exp: Optional[str]
            Optional filter expression appended to filters generated from the other arguments.
        page: int
            Page number to retrieve.
        page_size: int
            Maximum number of records to retrieve per page.
        raw: bool
            When True, return the raw requests Response instead of a DataFrame.
        paginate: bool
            When True, retrieve all available pages.

        Returns
        -------
        DataFrame or Response
            A normalized pandas DataFrame, or the raw response when ``raw=True``."""
        filter_params: list[str] = []
        filter_params.append(list_to_filter("projectName", project_name))
        filter_params.append(list_to_filter("projectNameNative", project_name_native))
        filter_params.append(list_to_filter("projectPhase", project_phase))
        filter_params.append(list_to_filter("projectNameFull", project_name_full))
        filter_params.append(list_to_filter("recordID", record_id))
        filter_params.append(list_to_filter("technology", technology))
        filter_params.append(list_to_filter("technologyMajor", technology_major))
        filter_params.append(
            list_to_filter("technologiesPresent", technologies_present)
        )
        filter_params.append(list_to_filter("isHybridProject", is_hybrid_project))
        filter_params.append(list_to_filter("tenderName", tender_name))
        filter_params.append(list_to_filter("isTenderedProject", is_tendered_project))
        filter_params.append(list_to_filter("geography", geography))
        filter_params.append(list_to_filter("isoRtoRegion", iso_rto_region))
        filter_params.append(list_to_filter("regionMinor", region_minor))
        filter_params.append(list_to_filter("regionMajor", region_major))
        filter_params.append(list_to_filter("stateProvince", state_province))
        filter_params.append(list_to_filter("cityCounty", city_county))
        filter_params.append(list_to_filter("latitude", latitude))
        filter_params.append(list_to_filter("longitude", longitude))
        filter_params.append(list_to_filter("projectStatus", project_status))
        filter_params.append(list_to_filter("projectStatusMajor", project_status_major))
        filter_params.append(list_to_filter("projectCapacityUOM", project_capacity_uom))
        filter_params.append(list_to_filter("projectCapacityAC", project_capacity_ac))
        filter_params.append(list_to_filter("dateAnnounced", date_announced))
        if date_announced_lt is not None:
            filter_params.append(f'dateAnnounced < "{date_announced_lt}"')
        if date_announced_lte is not None:
            filter_params.append(f'dateAnnounced <= "{date_announced_lte}"')
        if date_announced_gt is not None:
            filter_params.append(f'dateAnnounced > "{date_announced_gt}"')
        if date_announced_gte is not None:
            filter_params.append(f'dateAnnounced >= "{date_announced_gte}"')
        filter_params.append(list_to_filter("yearAnnounced", year_announced))
        filter_params.append(
            list_to_filter("datePermittingCompletion", date_permitting_completion)
        )
        if date_permitting_completion_lt is not None:
            filter_params.append(
                f'datePermittingCompletion < "{date_permitting_completion_lt}"'
            )
        if date_permitting_completion_lte is not None:
            filter_params.append(
                f'datePermittingCompletion <= "{date_permitting_completion_lte}"'
            )
        if date_permitting_completion_gt is not None:
            filter_params.append(
                f'datePermittingCompletion > "{date_permitting_completion_gt}"'
            )
        if date_permitting_completion_gte is not None:
            filter_params.append(
                f'datePermittingCompletion >= "{date_permitting_completion_gte}"'
            )
        filter_params.append(list_to_filter("dateFinanced", date_financed))
        if date_financed_lt is not None:
            filter_params.append(f'dateFinanced < "{date_financed_lt}"')
        if date_financed_lte is not None:
            filter_params.append(f'dateFinanced <= "{date_financed_lte}"')
        if date_financed_gt is not None:
            filter_params.append(f'dateFinanced > "{date_financed_gt}"')
        if date_financed_gte is not None:
            filter_params.append(f'dateFinanced >= "{date_financed_gte}"')
        filter_params.append(list_to_filter("dateConstruction", date_construction))
        if date_construction_lt is not None:
            filter_params.append(f'dateConstruction < "{date_construction_lt}"')
        if date_construction_lte is not None:
            filter_params.append(f'dateConstruction <= "{date_construction_lte}"')
        if date_construction_gt is not None:
            filter_params.append(f'dateConstruction > "{date_construction_gt}"')
        if date_construction_gte is not None:
            filter_params.append(f'dateConstruction >= "{date_construction_gte}"')
        filter_params.append(list_to_filter("dateCompleted", date_completed))
        if date_completed_lt is not None:
            filter_params.append(f'dateCompleted < "{date_completed_lt}"')
        if date_completed_lte is not None:
            filter_params.append(f'dateCompleted <= "{date_completed_lte}"')
        if date_completed_gt is not None:
            filter_params.append(f'dateCompleted > "{date_completed_gt}"')
        if date_completed_gte is not None:
            filter_params.append(f'dateCompleted >= "{date_completed_gte}"')
        filter_params.append(list_to_filter("dateOnline", date_online))
        if date_online_lt is not None:
            filter_params.append(f'dateOnline < "{date_online_lt}"')
        if date_online_lte is not None:
            filter_params.append(f'dateOnline <= "{date_online_lte}"')
        if date_online_gt is not None:
            filter_params.append(f'dateOnline > "{date_online_gt}"')
        if date_online_gte is not None:
            filter_params.append(f'dateOnline >= "{date_online_gte}"')
        filter_params.append(list_to_filter("yearOnline", year_online))
        filter_params.append(list_to_filter("dateOffline", date_offline))
        if date_offline_lt is not None:
            filter_params.append(f'dateOffline < "{date_offline_lt}"')
        if date_offline_lte is not None:
            filter_params.append(f'dateOffline <= "{date_offline_lte}"')
        if date_offline_gt is not None:
            filter_params.append(f'dateOffline > "{date_offline_gt}"')
        if date_offline_gte is not None:
            filter_params.append(f'dateOffline >= "{date_offline_gte}"')
        filter_params.append(list_to_filter("yearOffline", year_offline))
        filter_params.append(
            list_to_filter("cSPProjectApplication", c_sp_project_application)
        )
        filter_params.append(
            list_to_filter(
                "cSPProjectReceiverOutletTemperatureCelsius",
                c_sp_project_receiver_outlet_temperature_celsius,
            )
        )
        filter_params.append(
            list_to_filter("cSPProjectSiteAreaSqKm", c_sp_project_site_area_sq_km)
        )
        filter_params.append(
            list_to_filter(
                "cSPProjectCollectorFieldSizeSqKm",
                c_sp_project_collector_field_size_sq_km,
            )
        )
        filter_params.append(
            list_to_filter("cSPProjectCoolingSystem", c_sp_project_cooling_system)
        )
        filter_params.append(
            list_to_filter(
                "cSPProjectThermodynamicCycle", c_sp_project_thermodynamic_cycle
            )
        )
        filter_params.append(
            list_to_filter(
                "cSPProjectHeatTransferFluidType", c_sp_project_heat_transfer_fluid_type
            )
        )
        filter_params.append(
            list_to_filter(
                "cSPProjectPrimaryTechnology", c_sp_project_primary_technology
            )
        )
        filter_params.append(
            list_to_filter("cSPProjectSubTechnology", c_sp_project_sub_technology)
        )
        filter_params.append(
            list_to_filter(
                "cSPProjectCoreTechnologySupplier",
                c_sp_project_core_technology_supplier,
            )
        )
        filter_params.append(
            list_to_filter(
                "cSPProjectPrimaryEnergyType", c_sp_project_primary_energy_type
            )
        )
        filter_params.append(
            list_to_filter("cSPProjectSolarResource", c_sp_project_solar_resource)
        )
        filter_params.append(
            list_to_filter("cSPProjectCSPMultiple", c_sp_project_csp_multiple)
        )
        filter_params.append(
            list_to_filter(
                "cSPProjectExpectedGenerationMWh", c_sp_project_expected_generation_m_wh
            )
        )
        filter_params.append(
            list_to_filter(
                "cSPProjectEstimatedCapacityFactor",
                c_sp_project_estimated_capacity_factor,
            )
        )
        filter_params.append(list_to_filter("investmentCurrency", investment_currency))
        filter_params.append(list_to_filter("investmentValue", investment_value))
        filter_params.append(list_to_filter("investmentUSDValue", investment_usd_value))
        filter_params.append(
            list_to_filter("capexSupportSchemeName", capex_support_scheme_name)
        )
        filter_params.append(list_to_filter("hasCapexSupport", has_capex_support))
        filter_params.append(list_to_filter("financingCurrency", financing_currency))
        filter_params.append(list_to_filter("financingValue", financing_value))
        filter_params.append(list_to_filter("financingUSDValue", financing_usd_value))
        filter_params.append(list_to_filter("financingProvider", financing_provider))
        filter_params.append(list_to_filter("fundingCurrency", funding_currency))
        filter_params.append(list_to_filter("fundingValue", funding_value))
        filter_params.append(list_to_filter("fundingUSDValue", funding_usd_value))
        filter_params.append(list_to_filter("fundingProvider", funding_provider))
        filter_params.append(
            list_to_filter("projectSPVCompanyName", project_spv_company_name)
        )
        filter_params.append(list_to_filter("developer", developer))
        filter_params.append(list_to_filter("operator", operator))
        filter_params.append(list_to_filter("epcContractor", epc_contractor))
        filter_params.append(list_to_filter("oandMContractor", oand_m_contractor))
        filter_params.append(
            list_to_filter("oandMContractStartDate", oand_m_contract_start_date)
        )
        if oand_m_contract_start_date_lt is not None:
            filter_params.append(
                f'oandMContractStartDate < "{oand_m_contract_start_date_lt}"'
            )
        if oand_m_contract_start_date_lte is not None:
            filter_params.append(
                f'oandMContractStartDate <= "{oand_m_contract_start_date_lte}"'
            )
        if oand_m_contract_start_date_gt is not None:
            filter_params.append(
                f'oandMContractStartDate > "{oand_m_contract_start_date_gt}"'
            )
        if oand_m_contract_start_date_gte is not None:
            filter_params.append(
                f'oandMContractStartDate >= "{oand_m_contract_start_date_gte}"'
            )
        filter_params.append(list_to_filter("oandMDurationYear", oand_m_duration_year))
        filter_params.append(
            list_to_filter("oandMContractEndDate", oand_m_contract_end_date)
        )
        if oand_m_contract_end_date_lt is not None:
            filter_params.append(
                f'oandMContractEndDate < "{oand_m_contract_end_date_lt}"'
            )
        if oand_m_contract_end_date_lte is not None:
            filter_params.append(
                f'oandMContractEndDate <= "{oand_m_contract_end_date_lte}"'
            )
        if oand_m_contract_end_date_gt is not None:
            filter_params.append(
                f'oandMContractEndDate > "{oand_m_contract_end_date_gt}"'
            )
        if oand_m_contract_end_date_gte is not None:
            filter_params.append(
                f'oandMContractEndDate >= "{oand_m_contract_end_date_gte}"'
            )
        filter_params.append(list_to_filter("primaryOwner", primary_owner))
        filter_params.append(list_to_filter("primaryOwnerShare", primary_owner_share))
        filter_params.append(list_to_filter("otherOwner", other_owner))
        filter_params.append(list_to_filter("legacyOwner", legacy_owner))
        filter_params.append(list_to_filter("offtakeName", offtake_name))
        filter_params.append(
            list_to_filter(
                "cSPProjectControlSystemSupplier", c_sp_project_control_system_supplier
            )
        )
        filter_params.append(
            list_to_filter("cSPProjectDesigner", c_sp_project_designer)
        )
        filter_params.append(
            list_to_filter(
                "cSPProjectHeatTransferFluidSupplier",
                c_sp_project_heat_transfer_fluid_supplier,
            )
        )
        filter_params.append(
            list_to_filter("cSPProjectReceiverSupplier", c_sp_project_receiver_supplier)
        )
        filter_params.append(
            list_to_filter(
                "cSPProjectHeliostatEngineer", c_sp_project_heliostat_engineer
            )
        )
        filter_params.append(
            list_to_filter("cSPProjectMirrorSupplier", c_sp_project_mirror_supplier)
        )
        filter_params.append(
            list_to_filter(
                "cSPProjectHeliostatSupplier", c_sp_project_heliostat_supplier
            )
        )
        filter_params.append(
            list_to_filter("cSPProjectTurbineSupplier", c_sp_project_turbine_supplier)
        )
        filter_params.append(
            list_to_filter(
                "cSPProjectBalanceOfPlantSupplier",
                c_sp_project_balance_of_plant_supplier,
            )
        )
        filter_params.append(list_to_filter("createdTime", created_time))
        if created_time_lt is not None:
            filter_params.append(f'createdTime < "{created_time_lt}"')
        if created_time_lte is not None:
            filter_params.append(f'createdTime <= "{created_time_lte}"')
        if created_time_gt is not None:
            filter_params.append(f'createdTime > "{created_time_gt}"')
        if created_time_gte is not None:
            filter_params.append(f'createdTime >= "{created_time_gte}"')
        filter_params.append(list_to_filter("modifiedTime", modified_time))
        if modified_time_lt is not None:
            filter_params.append(f'modifiedTime < "{modified_time_lt}"')
        if modified_time_lte is not None:
            filter_params.append(f'modifiedTime <= "{modified_time_lte}"')
        if modified_time_gt is not None:
            filter_params.append(f'modifiedTime > "{modified_time_gt}"')
        if modified_time_gte is not None:
            filter_params.append(f'modifiedTime >= "{modified_time_gte}"')
        filter_params = [fp for fp in filter_params if fp != ""]
        if filter_exp is None:
            filter_exp = " AND ".join(filter_params)
        elif filter_params:
            filter_exp = " AND ".join(filter_params) + " AND (" + filter_exp + ")"
        params = {"page": page, "pageSize": page_size, "filter": filter_exp}
        return get_data(
            path="analytics/cet/projects/v1/csp",
            params=params,
            df_fn=self._convert_to_df,
            raw=raw,
            paginate=paginate,
        )

    def get_ccus(
        self,
        *,
        project_name: Optional[Union[list[str], Series[str], str]] = None,
        project_name_native: Optional[Union[list[str], Series[str], str]] = None,
        project_phase: Optional[Union[list[str], Series[str], str]] = None,
        project_name_full: Optional[Union[list[str], Series[str], str]] = None,
        record_id: Optional[Union[list[str], Series[str], str]] = None,
        technology: Optional[Union[list[str], Series[str], str]] = None,
        technology_major: Optional[Union[list[str], Series[str], str]] = None,
        technologies_present: Optional[Union[list[str], Series[str], str]] = None,
        is_hybrid_project: Optional[Union[list[str], Series[str], str]] = None,
        is_blue_hydrogen_project: Optional[Union[list[str], Series[str], str]] = None,
        blue_hydrogen_project_name: Optional[Union[list[str], Series[str], str]] = None,
        blue_hydrogen_project_record_id: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        tender_name: Optional[Union[list[str], Series[str], str]] = None,
        is_tendered_project: Optional[Union[list[str], Series[str], str]] = None,
        geography: Optional[Union[list[str], Series[str], str]] = None,
        iso_rto_region: Optional[Union[list[str], Series[str], str]] = None,
        region_minor: Optional[Union[list[str], Series[str], str]] = None,
        region_major: Optional[Union[list[str], Series[str], str]] = None,
        state_province: Optional[Union[list[str], Series[str], str]] = None,
        city_county: Optional[Union[list[str], Series[str], str]] = None,
        latitude: Optional[Union[list[str], Series[str], str]] = None,
        longitude: Optional[Union[list[str], Series[str], str]] = None,
        project_status: Optional[Union[list[str], Series[str], str]] = None,
        project_status_major: Optional[Union[list[str], Series[str], str]] = None,
        project_capacity_uom: Optional[Union[list[str], Series[str], str]] = None,
        project_supply_capacity_ac: Optional[Union[list[str], Series[str], str]] = None,
        c_o2_capture_capacity_uom: Optional[Union[list[str], Series[str], str]] = None,
        project_co2_capture_capacity_per_year: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        c_cus_project_scope: Optional[Union[list[str], Series[str], str]] = None,
        c_cus_project_application: Optional[Union[list[str], Series[str], str]] = None,
        c_cus_project_emission_source: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        c_cus_project_scale: Optional[Union[list[str], Series[str], str]] = None,
        is_ccus_hub: Optional[Union[list[str], Series[str], str]] = None,
        c_cus_hub_name: Optional[Union[list[str], Series[str], str]] = None,
        co2_capture_technology: Optional[Union[list[str], Series[str], str]] = None,
        c_cus_project_utilization_or_storage: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        c_cus_project_storage_site_details: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        c_cus_project_technology_solution: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        c_cus_project_carbon_use: Optional[Union[list[str], Series[str], str]] = None,
        c_cus_project_carbon_use_details: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        c_cus_project_capture_technology: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        c_cus_project_capture_technology_detail: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        carbon_capture_technology_supplier: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        date_announced: Optional[date] = None,
        date_announced_lt: Optional[date] = None,
        date_announced_lte: Optional[date] = None,
        date_announced_gt: Optional[date] = None,
        date_announced_gte: Optional[date] = None,
        year_announced: Optional[Union[list[str], Series[str], str]] = None,
        date_completed_after_feasibility: Optional[date] = None,
        date_completed_after_feasibility_lt: Optional[date] = None,
        date_completed_after_feasibility_lte: Optional[date] = None,
        date_completed_after_feasibility_gt: Optional[date] = None,
        date_completed_after_feasibility_gte: Optional[date] = None,
        date_permitting_completion: Optional[date] = None,
        date_permitting_completion_lt: Optional[date] = None,
        date_permitting_completion_lte: Optional[date] = None,
        date_permitting_completion_gt: Optional[date] = None,
        date_permitting_completion_gte: Optional[date] = None,
        date_financed: Optional[date] = None,
        date_financed_lt: Optional[date] = None,
        date_financed_lte: Optional[date] = None,
        date_financed_gt: Optional[date] = None,
        date_financed_gte: Optional[date] = None,
        date_construction: Optional[date] = None,
        date_construction_lt: Optional[date] = None,
        date_construction_lte: Optional[date] = None,
        date_construction_gt: Optional[date] = None,
        date_construction_gte: Optional[date] = None,
        date_completed: Optional[date] = None,
        date_completed_lt: Optional[date] = None,
        date_completed_lte: Optional[date] = None,
        date_completed_gt: Optional[date] = None,
        date_completed_gte: Optional[date] = None,
        date_online: Optional[date] = None,
        date_online_lt: Optional[date] = None,
        date_online_lte: Optional[date] = None,
        date_online_gt: Optional[date] = None,
        date_online_gte: Optional[date] = None,
        year_online: Optional[Union[list[str], Series[str], str]] = None,
        date_offline: Optional[date] = None,
        date_offline_lt: Optional[date] = None,
        date_offline_lte: Optional[date] = None,
        date_offline_gt: Optional[date] = None,
        date_offline_gte: Optional[date] = None,
        year_offline: Optional[Union[list[str], Series[str], str]] = None,
        investment_currency: Optional[Union[list[str], Series[str], str]] = None,
        investment_value: Optional[Union[list[str], Series[str], str]] = None,
        investment_usd_value: Optional[Union[list[str], Series[str], str]] = None,
        capex_support_scheme_name: Optional[Union[list[str], Series[str], str]] = None,
        has_capex_support: Optional[Union[list[str], Series[str], str]] = None,
        financing_currency: Optional[Union[list[str], Series[str], str]] = None,
        financing_value: Optional[Union[list[str], Series[str], str]] = None,
        financing_usd_value: Optional[Union[list[str], Series[str], str]] = None,
        financing_provider: Optional[Union[list[str], Series[str], str]] = None,
        funding_currency: Optional[Union[list[str], Series[str], str]] = None,
        funding_value: Optional[Union[list[str], Series[str], str]] = None,
        funding_usd_value: Optional[Union[list[str], Series[str], str]] = None,
        funding_provider: Optional[Union[list[str], Series[str], str]] = None,
        project_spv_company_name: Optional[Union[list[str], Series[str], str]] = None,
        c_cus_project_capture_lead: Optional[Union[list[str], Series[str], str]] = None,
        c_cus_project_transport_lead: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        c_cus_project_storage_lead: Optional[Union[list[str], Series[str], str]] = None,
        developer: Optional[Union[list[str], Series[str], str]] = None,
        operator: Optional[Union[list[str], Series[str], str]] = None,
        epc_contractor: Optional[Union[list[str], Series[str], str]] = None,
        feed_contractor: Optional[Union[list[str], Series[str], str]] = None,
        oand_m_contractor: Optional[Union[list[str], Series[str], str]] = None,
        oand_m_contract_start_date: Optional[date] = None,
        oand_m_contract_start_date_lt: Optional[date] = None,
        oand_m_contract_start_date_lte: Optional[date] = None,
        oand_m_contract_start_date_gt: Optional[date] = None,
        oand_m_contract_start_date_gte: Optional[date] = None,
        oand_m_duration_year: Optional[Union[list[str], Series[str], str]] = None,
        oand_m_contract_end_date: Optional[date] = None,
        oand_m_contract_end_date_lt: Optional[date] = None,
        oand_m_contract_end_date_lte: Optional[date] = None,
        oand_m_contract_end_date_gt: Optional[date] = None,
        oand_m_contract_end_date_gte: Optional[date] = None,
        primary_owner: Optional[Union[list[str], Series[str], str]] = None,
        primary_owner_share: Optional[Union[list[str], Series[str], str]] = None,
        other_owner: Optional[Union[list[str], Series[str], str]] = None,
        legacy_owner: Optional[Union[list[str], Series[str], str]] = None,
        c_cus_project_eor_present: Optional[Union[list[str], Series[str], str]] = None,
        c_cus_project_offtaker_eor: Optional[Union[list[str], Series[str], str]] = None,
        created_time: Optional[date] = None,
        created_time_lt: Optional[date] = None,
        created_time_lte: Optional[date] = None,
        created_time_gt: Optional[date] = None,
        created_time_gte: Optional[date] = None,
        modified_time: Optional[date] = None,
        modified_time_lt: Optional[date] = None,
        modified_time_lte: Optional[date] = None,
        modified_time_gt: Optional[date] = None,
        modified_time_gte: Optional[date] = None,
        filter_exp: Optional[str] = None,
        page: int = 1,
        page_size: int = 5000,
        raw: bool = False,
        paginate: bool = False,
    ) -> Union[DataFrame, Response]:
        """Get data from the ccus dataset (CCUS Projects).

        Table of key data points relating to carbon capture, utilization and storage plants, including information on location, capacity, stakeholders, technology, status and more.

        Parameters
        ----------
        project_name: Optional[Union[list[str], Series[str], str]]
            Official or publicly known name of the project. Used for project-level tracking and correlation with asset databases.
        project_name_native: Optional[Union[list[str], Series[str], str]]
            Native or local-language version of the project name, if applicable. Supports regional context and enhances recognition in non-English-speaking markets.
        project_phase: Optional[Union[list[str], Series[str], str]]
            Indicates the specific stage or phase of the project’s development, such as Phase 1, Phase 2, Pilot, or Expansion. For instance it helps differentiate between multiple phases within a single wind farm or cluster.
        project_name_full: Optional[Union[list[str], Series[str], str]]
            Extended full name of the project created by amalgamating the project name with the project phase.
        record_id: Optional[Union[list[str], Series[str], str]]
            A unique alphanumeric identifier assigned to each record using internal naming conventions. The format ensures consistency, deduplication, and cross-system integration. Each ID includes a team/source prefix (e.g., CET), a technology tag (e.g., ESS, WIND, PV), a concept label indicating asset type (e.g., PROJ for project, FAC for factory), and a sequential numeric code (e.g., CETPROJSMR8, CETESSFAC1194)
        technology: Optional[Union[list[str], Series[str], str]]
            The primary energy generation, storage, transmission, or conversion technology associated with the asset or facility.
        technology_major: Optional[Union[list[str], Series[str], str]]
            The top-level category representing the hierarchical parent of the specific technology. It provides a generalized classification of the asset's function within the energy system (e.g., power generation, energy storage, hydrogen production)
        technologies_present: Optional[Union[list[str], Series[str], str]]
            Field listing all technologies deployed within the hybrid project (e.g., Wind, Solar, Energy Storage, Hydrogen). Enables multi-technology tracking and categorization.
        is_hybrid_project: Optional[Union[list[str], Series[str], str]]
            Binary flag (Yes/No) indicating whether the project integrates multiple technologies (e.g., wind-solar hybrid, wind-storage hybrid). Used to identify hybridization in project architecture.
        is_blue_hydrogen_project: Optional[Union[list[str], Series[str], str]]
            Binary (yes/no) selection that designates whether the project involves the production of blue hydrogen.
        blue_hydrogen_project_name: Optional[Union[list[str], Series[str], str]]
            Name of the project in corresponding hydrogen database if the project is blue hydrogen project
        blue_hydrogen_project_record_id: Optional[Union[list[str], Series[str], str]]
            Record ID of the project in corresponding hydrogen database if the project is blue hydrogen project
        tender_name: Optional[Union[list[str], Series[str], str]]
            Name of the tender associated with the project.
        is_tendered_project: Optional[Union[list[str], Series[str], str]]
            Indicator of whether the project has gone through a formal tendering process.
        geography: Optional[Union[list[str], Series[str], str]]
            Official S&P Global Ontology classification for geography and regions
        iso_rto_region: Optional[Union[list[str], Series[str], str]]
            Indicates the Independent System Operator (ISO) or Regional Transmission Organization (RTO) jurisdiction the project falls under. Primarily used for U.S.-based projects to classify grid connectivity zones such as PJM, ERCOT, MISO, CAISO, etc. Enables transmission-level segmentation and regulatory analysis.
        region_minor: Optional[Union[list[str], Series[str], str]]
            Subregional grouping derived from Geography to enable structured aggregation and analysis. Examples: Southeast Asia, Central Europe, East Africa.
        region_major: Optional[Union[list[str], Series[str], str]]
            High-level macro-region associated with the Geography, used for global rollups and strategic segmentation. Examples: Asia Pacific, Europe, Middle East & Africa, Americas.
        state_province: Optional[Union[list[str], Series[str], str]]
            Name of the state, province, or equivalent first-level administrative division associated with the geography.
        city_county: Optional[Union[list[str], Series[str], str]]
            Name of the city, municipality, or county where the entity (e.g., factory, plant, project site) is located.
        latitude: Optional[Union[list[str], Series[str], str]]
            Latitude coordinate of the asset location, stored in decimal format.
        longitude: Optional[Union[list[str], Series[str], str]]
            Longitude coordinate of the factory location, stored in decimal format.
        project_status: Optional[Union[list[str], Series[str], str]]
            Granular lifecycle status of the project based on public disclosures or internal tracking. Values reflect specific development stages such as “Announced,” “Permitted,” “Under Construction,” “Operational,” or “Decommissioned.” Serves as the base for categorization into broader lifecycle groups.
        project_status_major: Optional[Union[list[str], Series[str], str]]
            Standardized parent category that groups granular project statuses into broader lifecycle stages such as “Planned,” “Construction,” “Operating,” or “Retired.” Used for simplified filtering and high-level comparison across technologies and geographies.
        project_capacity_uom: Optional[Union[list[str], Series[str], str]]
            Reference to the official S&P Global Ontology unit of measure (e.g., megawatts, metric tons).
        project_supply_capacity_ac: Optional[Union[list[str], Series[str], str]]
            AC capacity of the upstream facility supplying CO₂ to the CCUS project, typically a power plant.
        c_o2_capture_capacity_uom: Optional[Union[list[str], Series[str], str]]
            Unit of measurement for the CO2 capture capacity
        project_co2_capture_capacity_per_year: Optional[Union[list[str], Series[str], str]]
            Total installed or planned project capacity measured in Million metric tons of CO2 (MtCO2).
        c_cus_project_scope: Optional[Union[list[str], Series[str], str]]
            Indicates the scope of the project operational or under development to include various components of the value chain. Hub related capture projects are listed as capture and the infrastructure of the CCUS hubs are marked as transport and storage respectively.
        c_cus_project_application: Optional[Union[list[str], Series[str], str]]
            Indicates the general category of the industrial sectors that the project's associated with.
        c_cus_project_emission_source: Optional[Union[list[str], Series[str], str]]
            Indicates the source of the emission that the project is or intended to capture from.
        c_cus_project_scale: Optional[Union[list[str], Series[str], str]]
            Indicates the scale of the project categorized into 3 general buckets: pilot projects refer to the projects with the capacity smaller than 100,000 metric tons of CO2 annually; Small projects refer to the projects larger than 100,000 but no more than 400,000 metric tons of CO2 annually; Large projects are commercial projects with capacity more than 400,000 metric ton of CO2 annually.
        is_ccus_hub: Optional[Union[list[str], Series[str], str]]
            Yes/No flag indicating whether the CCUS project is associated with a hub development
        c_cus_hub_name: Optional[Union[list[str], Series[str], str]]
            Name of the CCUS hub if the project's involved.
        co2_capture_technology: Optional[Union[list[str], Series[str], str]]
            Indicates type of the capture system design that's involved in the project ranging from pre-combustion, post-combustion, oxy-combustion to inherent capture.
        c_cus_project_utilization_or_storage: Optional[Union[list[str], Series[str], str]]
            Indicates the categories of the sites for CO2 destinations, whether it's utilization and storage.
        c_cus_project_storage_site_details: Optional[Union[list[str], Series[str], str]]
            Additional information of the storage site
        c_cus_project_technology_solution: Optional[Union[list[str], Series[str], str]]
            Indicates the type of the CCUS capture system ranging from CCS, CCU to DAC (direct air capture).
        c_cus_project_carbon_use: Optional[Union[list[str], Series[str], str]]
            Indicates the type of the CO2 destinations that the captured CO2 is used/stored.
        c_cus_project_carbon_use_details: Optional[Union[list[str], Series[str], str]]
            Indicates detailed information about the CO2 destinations that the captured CO2 is used/stored.
        c_cus_project_capture_technology: Optional[Union[list[str], Series[str], str]]
            Indicates the category of the CO2 capture technology associated with the project.
        c_cus_project_capture_technology_detail: Optional[Union[list[str], Series[str], str]]
            Indicates the detailed information about the CO2 capture technology associated with the project.
        carbon_capture_technology_supplier: Optional[Union[list[str], Series[str], str]]
            Name of the company supplying the carbon capture technologies. Represents the main technology provider.
        date_announced: Optional[date]
            Full date when the entity (e.g., factory, asset, equipment supply contract, or project) was publicly announced or disclosed by a stakeholder. (DD/MM/YYYY)
        date_announced_lt: Optional[date]
            Filter records where date announced is less than the supplied date.
        date_announced_lte: Optional[date]
            Filter records where date announced is less than or equal to the supplied date.
        date_announced_gt: Optional[date]
            Filter records where date announced is greater than the supplied date.
        date_announced_gte: Optional[date]
            Filter records where date announced is greater than or equal to the supplied date.
        year_announced: Optional[Union[list[str], Series[str], str]]
            Calendar year in which the entity (e.g., factory, asset, equipment supply contract, or project) was publicly announced. (YYYY)
        date_completed_after_feasibility: Optional[date]
            Full date when the project completed all required feasibility studies and waiting for financing decisions. Indicates regulatory readiness to proceed to reach FID/construction. (MM/DD/YYYY)
        date_completed_after_feasibility_lt: Optional[date]
            Filter records where date completed after feasibility is less than the supplied date.
        date_completed_after_feasibility_lte: Optional[date]
            Filter records where date completed after feasibility is less than or equal to the supplied date.
        date_completed_after_feasibility_gt: Optional[date]
            Filter records where date completed after feasibility is greater than the supplied date.
        date_completed_after_feasibility_gte: Optional[date]
            Filter records where date completed after feasibility is greater than or equal to the supplied date.
        date_permitting_completion: Optional[date]
            Full date when the project completed all required permitting or regulatory approvals. Indicates regulatory readiness to proceed to financing or construction. (MM/DD/YYYY)
        date_permitting_completion_lt: Optional[date]
            Filter records where date permitting completion is less than the supplied date.
        date_permitting_completion_lte: Optional[date]
            Filter records where date permitting completion is less than or equal to the supplied date.
        date_permitting_completion_gt: Optional[date]
            Filter records where date permitting completion is greater than the supplied date.
        date_permitting_completion_gte: Optional[date]
            Filter records where date permitting completion is greater than or equal to the supplied date.
        date_financed: Optional[date]
            Full date when the project achieved financial close or secured binding financing commitments. Used to mark the start of execution phase. (MM/DD/YYYY)
        date_financed_lt: Optional[date]
            Filter records where date financed is less than the supplied date.
        date_financed_lte: Optional[date]
            Filter records where date financed is less than or equal to the supplied date.
        date_financed_gt: Optional[date]
            Filter records where date financed is greater than the supplied date.
        date_financed_gte: Optional[date]
            Filter records where date financed is greater than or equal to the supplied date.
        date_construction: Optional[date]
            Full date when construction or physical build-out of the entity (e.g., factory, asset, project) commenced. Typically marks the start of civil works or infrastructure installation. (DD/MM/YYYY)
        date_construction_lt: Optional[date]
            Filter records where date construction is less than the supplied date.
        date_construction_lte: Optional[date]
            Filter records where date construction is less than or equal to the supplied date.
        date_construction_gt: Optional[date]
            Filter records where date construction is greater than the supplied date.
        date_construction_gte: Optional[date]
            Filter records where date construction is greater than or equal to the supplied date.
        date_completed: Optional[date]
            Full date when major construction activities for the project were completed. May precede grid interconnection or commissioning. (MM/DD/YYYY)
        date_completed_lt: Optional[date]
            Filter records where date completed is less than the supplied date.
        date_completed_lte: Optional[date]
            Filter records where date completed is less than or equal to the supplied date.
        date_completed_gt: Optional[date]
            Filter records where date completed is greater than the supplied date.
        date_completed_gte: Optional[date]
            Filter records where date completed is greater than or equal to the supplied date.
        date_online: Optional[date]
            Full date when the project was commissioned and began generating power or delivering product or equipment. Used to confirm the start date for commercial operations.
        date_online_lt: Optional[date]
            Filter records where date online is less than the supplied date.
        date_online_lte: Optional[date]
            Filter records where date online is less than or equal to the supplied date.
        date_online_gt: Optional[date]
            Filter records where date online is greater than the supplied date.
        date_online_gte: Optional[date]
            Filter records where date online is greater than or equal to the supplied date.
        year_online: Optional[Union[list[str], Series[str], str]]
            Calendar year in which the entity (e.g., factory, asset, project) became operational or entered into service. (YYYY)
        date_offline: Optional[date]
            Full date when the entity (e.g., factory, asset, project) ceased operations, was decommissioned, or formally retired. (DD/MM/YYYY)
        date_offline_lt: Optional[date]
            Filter records where date offline is less than the supplied date.
        date_offline_lte: Optional[date]
            Filter records where date offline is less than or equal to the supplied date.
        date_offline_gt: Optional[date]
            Filter records where date offline is greater than the supplied date.
        date_offline_gte: Optional[date]
            Filter records where date offline is greater than or equal to the supplied date.
        year_offline: Optional[Union[list[str], Series[str], str]]
            Calendar year in which the entity (e.g., factory, asset, project) ceased operations, was decommissioned, or formally retired. (YYYY)
        investment_currency: Optional[Union[list[str], Series[str], str]]
            Reference to the official currency associated with the total investment value.
        investment_value: Optional[Union[list[str], Series[str], str]]
            Total investment value associated with the entity, expressed in the designated investment currency. Represents capital expenditure for establishment, procurement, or expansion activities.
        investment_usd_value: Optional[Union[list[str], Series[str], str]]
            Total investment value associated with the entity, expressed in the designated investment currency. Represents capital expenditure for establishment, procurement, or expansion activities.
        capex_support_scheme_name: Optional[Union[list[str], Series[str], str]]
            Name of the capital expenditure (CapEx) support scheme under which the project is funded or incentivized.
        has_capex_support: Optional[Union[list[str], Series[str], str]]
            Binary flag (Yes/No) indicating whether the project receives any capital expenditure (CAPEX) support
        financing_currency: Optional[Union[list[str], Series[str], str]]
            Reference to the official currency associated with the total investment value.
        financing_value: Optional[Union[list[str], Series[str], str]]
            Total financing value associated with the entity, expressed in the designated financing currency. Represents debt-based or repayable capital secured for construction, development, or procurement activities.
        financing_usd_value: Optional[Union[list[str], Series[str], str]]
            Total financing value associated with the entity, expressed in the designated financing currency. Represents debt-based or repayable capital secured for construction, development, or procurement activities.
        financing_provider: Optional[Union[list[str], Series[str], str]]
            Name of the company or financial institution providing financing for the entity (e.g., factory, port, or project). Represents a source of repayable capital such as loans, credit facilities, or structured finance instruments.
        funding_currency: Optional[Union[list[str], Series[str], str]]
            Reference to the official currency associated with the total funding value.
        funding_value: Optional[Union[list[str], Series[str], str]]
            Total funding value associated with the entity, expressed in the designated funding currency. Represents non-repayable capital received through grants, subsidies, or public programs that do not require financial return.
        funding_usd_value: Optional[Union[list[str], Series[str], str]]
            Total funding value associated with the entity, expressed in the designated funding currency. Represents non-repayable capital received through grants, subsidies, or public programs that do not require financial return.
        funding_provider: Optional[Union[list[str], Series[str], str]]
            Name of the organization or agency providing funding for the entity (e.g., factory, port, or project). Represents a source of non-repayable capital such as grants, subsidies, or public incentive programs.
        project_spv_company_name: Optional[Union[list[str], Series[str], str]]
            Name of the Special Purpose Vehicle (SPV) company established specifically for the development, ownership, or operation of the project. SPVs are commonly used for isolating project risks and facilitating financing structures.
        c_cus_project_capture_lead: Optional[Union[list[str], Series[str], str]]
            Name of the primary company that leads the CO2 capture component of the project
        c_cus_project_transport_lead: Optional[Union[list[str], Series[str], str]]
            Name of the primary company that leads the CO2 transport component of the project
        c_cus_project_storage_lead: Optional[Union[list[str], Series[str], str]]
            Name of the primary company that leads the CO2 storage component of the project
        developer: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies responsible for developing the entity (e.g., project, factory, or asset). This field captures the entity that led or coordinated the development process.
        operator: Optional[Union[list[str], Series[str], str]]
            Name of the company responsible for operating the entity (e.g., factory, project, port). This entity oversees day-to-day management, execution, and operational activities.
        epc_contractor: Optional[Union[list[str], Series[str], str]]
            Name of the Engineering, Procurement, and Construction (EPC) contractor responsible for executing the project. This entity oversees turnkey delivery of the infrastructure.
        feed_contractor: Optional[Union[list[str], Series[str], str]]
            Name of the company or financial institution conducting the front-end engineering and design for the entity (e.g., factory, port, or project).
        oand_m_contractor: Optional[Union[list[str], Series[str], str]]
            Name of the company responsible for operations and maintenance (O&M) of the project. This entity manages day-to-day functioning, repairs, and ongoing performance.
        oand_m_contract_start_date: Optional[date]
            Full date when the operations and maintenance contract is scheduled to begin or was initiated. Used to establish the operational responsibility timeline. (MM/DD/YYYY)
        oand_m_contract_start_date_lt: Optional[date]
            Filter records where oand m contract start date is less than the supplied date.
        oand_m_contract_start_date_lte: Optional[date]
            Filter records where oand m contract start date is less than or equal to the supplied date.
        oand_m_contract_start_date_gt: Optional[date]
            Filter records where oand m contract start date is greater than the supplied date.
        oand_m_contract_start_date_gte: Optional[date]
            Filter records where oand m contract start date is greater than or equal to the supplied date.
        oand_m_duration_year: Optional[Union[list[str], Series[str], str]]
            Duration (in years) of the operations and maintenance (O&M) contract.
        oand_m_contract_end_date: Optional[date]
            Full date when the operations and maintenance (O&M) contract is scheduled to end. Calculated by adding the duration in years to the contract start date. (MM/DD/YYYY)
        oand_m_contract_end_date_lt: Optional[date]
            Filter records where oand m contract end date is less than the supplied date.
        oand_m_contract_end_date_lte: Optional[date]
            Filter records where oand m contract end date is less than or equal to the supplied date.
        oand_m_contract_end_date_gt: Optional[date]
            Filter records where oand m contract end date is greater than the supplied date.
        oand_m_contract_end_date_gte: Optional[date]
            Filter records where oand m contract end date is greater than or equal to the supplied date.
        primary_owner: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies designated as the primary owner of the entity (e.g., factory, port, or project). This entity is allocated a share of the associated capacity and typically plays a lead role in development, operation, or strategic control.
        primary_owner_share: Optional[Union[list[str], Series[str], str]]
            Comma-separated numeric values indicating the ownership share (%) allocated to each primary owner of the entity (e.g., factory, port, or project). The order of values must match the order of primary owners listed. Field may be left blank if ownership is equally distributed or unknown.
        other_owner: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies identified as secondary owners or stakeholders in the entity (e.g., factory, port, or project). These entities do not receive any allocation of the associated capacity but may participate in development, financing, or shared control.
        legacy_owner: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies previously designated as owner(s) of the entity (e.g., factory, port, or project). Used to capture historical ownership information no longer active in the current period.
        c_cus_project_eor_present: Optional[Union[list[str], Series[str], str]]
            Binary (Yes/No) questions to indicate that whether the project is or intended to dispose CO2 in enhanced oil recovery (EOR) practice.
        c_cus_project_offtaker_eor: Optional[Union[list[str], Series[str], str]]
            Name of the company that will purchase or utilize the CO2 captured in the CCUS project through Enhanced Oil Recovery (EOR) methods.
        created_time: Optional[date]
            Timestamp indicating when the factory record was first created in the system. Important for version tracking, internal audits, and source accountability.
        created_time_lt: Optional[date]
            Filter records where created time is less than the supplied date.
        created_time_lte: Optional[date]
            Filter records where created time is less than or equal to the supplied date.
        created_time_gt: Optional[date]
            Filter records where created time is greater than the supplied date.
        created_time_gte: Optional[date]
            Filter records where created time is greater than or equal to the supplied date.
        modified_time: Optional[date]
            Timestamp of the most recent update made to the factory record. Ensures traceability of changes.
        modified_time_lt: Optional[date]
            Filter records where modified time is less than the supplied date.
        modified_time_lte: Optional[date]
            Filter records where modified time is less than or equal to the supplied date.
        modified_time_gt: Optional[date]
            Filter records where modified time is greater than the supplied date.
        modified_time_gte: Optional[date]
            Filter records where modified time is greater than or equal to the supplied date.
        filter_exp: Optional[str]
            Optional filter expression appended to filters generated from the other arguments.
        page: int
            Page number to retrieve.
        page_size: int
            Maximum number of records to retrieve per page.
        raw: bool
            When True, return the raw requests Response instead of a DataFrame.
        paginate: bool
            When True, retrieve all available pages.

        Returns
        -------
        DataFrame or Response
            A normalized pandas DataFrame, or the raw response when ``raw=True``."""
        filter_params: list[str] = []
        filter_params.append(list_to_filter("projectName", project_name))
        filter_params.append(list_to_filter("projectNameNative", project_name_native))
        filter_params.append(list_to_filter("projectPhase", project_phase))
        filter_params.append(list_to_filter("projectNameFull", project_name_full))
        filter_params.append(list_to_filter("recordID", record_id))
        filter_params.append(list_to_filter("technology", technology))
        filter_params.append(list_to_filter("technologyMajor", technology_major))
        filter_params.append(
            list_to_filter("technologiesPresent", technologies_present)
        )
        filter_params.append(list_to_filter("isHybridProject", is_hybrid_project))
        filter_params.append(
            list_to_filter("isBlueHydrogenProject", is_blue_hydrogen_project)
        )
        filter_params.append(
            list_to_filter("blueHydrogenProjectName", blue_hydrogen_project_name)
        )
        filter_params.append(
            list_to_filter(
                "blueHydrogenProjectRecordID", blue_hydrogen_project_record_id
            )
        )
        filter_params.append(list_to_filter("tenderName", tender_name))
        filter_params.append(list_to_filter("isTenderedProject", is_tendered_project))
        filter_params.append(list_to_filter("geography", geography))
        filter_params.append(list_to_filter("isoRtoRegion", iso_rto_region))
        filter_params.append(list_to_filter("regionMinor", region_minor))
        filter_params.append(list_to_filter("regionMajor", region_major))
        filter_params.append(list_to_filter("stateProvince", state_province))
        filter_params.append(list_to_filter("cityCounty", city_county))
        filter_params.append(list_to_filter("latitude", latitude))
        filter_params.append(list_to_filter("longitude", longitude))
        filter_params.append(list_to_filter("projectStatus", project_status))
        filter_params.append(list_to_filter("projectStatusMajor", project_status_major))
        filter_params.append(list_to_filter("projectCapacityUOM", project_capacity_uom))
        filter_params.append(
            list_to_filter("projectSupplyCapacityAC", project_supply_capacity_ac)
        )
        filter_params.append(
            list_to_filter("cO2CaptureCapacityUOM", c_o2_capture_capacity_uom)
        )
        filter_params.append(
            list_to_filter(
                "projectCO2CaptureCapacityPerYear",
                project_co2_capture_capacity_per_year,
            )
        )
        filter_params.append(list_to_filter("cCUSProjectScope", c_cus_project_scope))
        filter_params.append(
            list_to_filter("cCUSProjectApplication", c_cus_project_application)
        )
        filter_params.append(
            list_to_filter("cCUSProjectEmissionSource", c_cus_project_emission_source)
        )
        filter_params.append(list_to_filter("cCUSProjectScale", c_cus_project_scale))
        filter_params.append(list_to_filter("isCCUSHub", is_ccus_hub))
        filter_params.append(list_to_filter("cCUSHubName", c_cus_hub_name))
        filter_params.append(
            list_to_filter("co2CaptureTechnology", co2_capture_technology)
        )
        filter_params.append(
            list_to_filter(
                "cCUSProjectUtilizationOrStorage", c_cus_project_utilization_or_storage
            )
        )
        filter_params.append(
            list_to_filter(
                "cCUSProjectStorageSiteDetails", c_cus_project_storage_site_details
            )
        )
        filter_params.append(
            list_to_filter(
                "cCUSProjectTechnologySolution", c_cus_project_technology_solution
            )
        )
        filter_params.append(
            list_to_filter("cCUSProjectCarbonUse", c_cus_project_carbon_use)
        )
        filter_params.append(
            list_to_filter(
                "cCUSProjectCarbonUseDetails", c_cus_project_carbon_use_details
            )
        )
        filter_params.append(
            list_to_filter(
                "cCUSProjectCaptureTechnology", c_cus_project_capture_technology
            )
        )
        filter_params.append(
            list_to_filter(
                "cCUSProjectCaptureTechnologyDetail",
                c_cus_project_capture_technology_detail,
            )
        )
        filter_params.append(
            list_to_filter(
                "carbonCaptureTechnologySupplier", carbon_capture_technology_supplier
            )
        )
        filter_params.append(list_to_filter("dateAnnounced", date_announced))
        if date_announced_lt is not None:
            filter_params.append(f'dateAnnounced < "{date_announced_lt}"')
        if date_announced_lte is not None:
            filter_params.append(f'dateAnnounced <= "{date_announced_lte}"')
        if date_announced_gt is not None:
            filter_params.append(f'dateAnnounced > "{date_announced_gt}"')
        if date_announced_gte is not None:
            filter_params.append(f'dateAnnounced >= "{date_announced_gte}"')
        filter_params.append(list_to_filter("yearAnnounced", year_announced))
        filter_params.append(
            list_to_filter(
                "dateCompletedAfterFeasibility", date_completed_after_feasibility
            )
        )
        if date_completed_after_feasibility_lt is not None:
            filter_params.append(
                f'dateCompletedAfterFeasibility < "{date_completed_after_feasibility_lt}"'
            )
        if date_completed_after_feasibility_lte is not None:
            filter_params.append(
                f'dateCompletedAfterFeasibility <= "{date_completed_after_feasibility_lte}"'
            )
        if date_completed_after_feasibility_gt is not None:
            filter_params.append(
                f'dateCompletedAfterFeasibility > "{date_completed_after_feasibility_gt}"'
            )
        if date_completed_after_feasibility_gte is not None:
            filter_params.append(
                f'dateCompletedAfterFeasibility >= "{date_completed_after_feasibility_gte}"'
            )
        filter_params.append(
            list_to_filter("datePermittingCompletion", date_permitting_completion)
        )
        if date_permitting_completion_lt is not None:
            filter_params.append(
                f'datePermittingCompletion < "{date_permitting_completion_lt}"'
            )
        if date_permitting_completion_lte is not None:
            filter_params.append(
                f'datePermittingCompletion <= "{date_permitting_completion_lte}"'
            )
        if date_permitting_completion_gt is not None:
            filter_params.append(
                f'datePermittingCompletion > "{date_permitting_completion_gt}"'
            )
        if date_permitting_completion_gte is not None:
            filter_params.append(
                f'datePermittingCompletion >= "{date_permitting_completion_gte}"'
            )
        filter_params.append(list_to_filter("dateFinanced", date_financed))
        if date_financed_lt is not None:
            filter_params.append(f'dateFinanced < "{date_financed_lt}"')
        if date_financed_lte is not None:
            filter_params.append(f'dateFinanced <= "{date_financed_lte}"')
        if date_financed_gt is not None:
            filter_params.append(f'dateFinanced > "{date_financed_gt}"')
        if date_financed_gte is not None:
            filter_params.append(f'dateFinanced >= "{date_financed_gte}"')
        filter_params.append(list_to_filter("dateConstruction", date_construction))
        if date_construction_lt is not None:
            filter_params.append(f'dateConstruction < "{date_construction_lt}"')
        if date_construction_lte is not None:
            filter_params.append(f'dateConstruction <= "{date_construction_lte}"')
        if date_construction_gt is not None:
            filter_params.append(f'dateConstruction > "{date_construction_gt}"')
        if date_construction_gte is not None:
            filter_params.append(f'dateConstruction >= "{date_construction_gte}"')
        filter_params.append(list_to_filter("dateCompleted", date_completed))
        if date_completed_lt is not None:
            filter_params.append(f'dateCompleted < "{date_completed_lt}"')
        if date_completed_lte is not None:
            filter_params.append(f'dateCompleted <= "{date_completed_lte}"')
        if date_completed_gt is not None:
            filter_params.append(f'dateCompleted > "{date_completed_gt}"')
        if date_completed_gte is not None:
            filter_params.append(f'dateCompleted >= "{date_completed_gte}"')
        filter_params.append(list_to_filter("dateOnline", date_online))
        if date_online_lt is not None:
            filter_params.append(f'dateOnline < "{date_online_lt}"')
        if date_online_lte is not None:
            filter_params.append(f'dateOnline <= "{date_online_lte}"')
        if date_online_gt is not None:
            filter_params.append(f'dateOnline > "{date_online_gt}"')
        if date_online_gte is not None:
            filter_params.append(f'dateOnline >= "{date_online_gte}"')
        filter_params.append(list_to_filter("yearOnline", year_online))
        filter_params.append(list_to_filter("dateOffline", date_offline))
        if date_offline_lt is not None:
            filter_params.append(f'dateOffline < "{date_offline_lt}"')
        if date_offline_lte is not None:
            filter_params.append(f'dateOffline <= "{date_offline_lte}"')
        if date_offline_gt is not None:
            filter_params.append(f'dateOffline > "{date_offline_gt}"')
        if date_offline_gte is not None:
            filter_params.append(f'dateOffline >= "{date_offline_gte}"')
        filter_params.append(list_to_filter("yearOffline", year_offline))
        filter_params.append(list_to_filter("investmentCurrency", investment_currency))
        filter_params.append(list_to_filter("investmentValue", investment_value))
        filter_params.append(list_to_filter("investmentUSDValue", investment_usd_value))
        filter_params.append(
            list_to_filter("capexSupportSchemeName", capex_support_scheme_name)
        )
        filter_params.append(list_to_filter("hasCapexSupport", has_capex_support))
        filter_params.append(list_to_filter("financingCurrency", financing_currency))
        filter_params.append(list_to_filter("financingValue", financing_value))
        filter_params.append(list_to_filter("financingUSDValue", financing_usd_value))
        filter_params.append(list_to_filter("financingProvider", financing_provider))
        filter_params.append(list_to_filter("fundingCurrency", funding_currency))
        filter_params.append(list_to_filter("fundingValue", funding_value))
        filter_params.append(list_to_filter("fundingUSDValue", funding_usd_value))
        filter_params.append(list_to_filter("fundingProvider", funding_provider))
        filter_params.append(
            list_to_filter("projectSPVCompanyName", project_spv_company_name)
        )
        filter_params.append(
            list_to_filter("cCUSProjectCaptureLead", c_cus_project_capture_lead)
        )
        filter_params.append(
            list_to_filter("cCUSProjectTransportLead", c_cus_project_transport_lead)
        )
        filter_params.append(
            list_to_filter("cCUSProjectStorageLead", c_cus_project_storage_lead)
        )
        filter_params.append(list_to_filter("developer", developer))
        filter_params.append(list_to_filter("operator", operator))
        filter_params.append(list_to_filter("epcContractor", epc_contractor))
        filter_params.append(list_to_filter("feedContractor", feed_contractor))
        filter_params.append(list_to_filter("oandMContractor", oand_m_contractor))
        filter_params.append(
            list_to_filter("oandMContractStartDate", oand_m_contract_start_date)
        )
        if oand_m_contract_start_date_lt is not None:
            filter_params.append(
                f'oandMContractStartDate < "{oand_m_contract_start_date_lt}"'
            )
        if oand_m_contract_start_date_lte is not None:
            filter_params.append(
                f'oandMContractStartDate <= "{oand_m_contract_start_date_lte}"'
            )
        if oand_m_contract_start_date_gt is not None:
            filter_params.append(
                f'oandMContractStartDate > "{oand_m_contract_start_date_gt}"'
            )
        if oand_m_contract_start_date_gte is not None:
            filter_params.append(
                f'oandMContractStartDate >= "{oand_m_contract_start_date_gte}"'
            )
        filter_params.append(list_to_filter("oandMDurationYear", oand_m_duration_year))
        filter_params.append(
            list_to_filter("oandMContractEndDate", oand_m_contract_end_date)
        )
        if oand_m_contract_end_date_lt is not None:
            filter_params.append(
                f'oandMContractEndDate < "{oand_m_contract_end_date_lt}"'
            )
        if oand_m_contract_end_date_lte is not None:
            filter_params.append(
                f'oandMContractEndDate <= "{oand_m_contract_end_date_lte}"'
            )
        if oand_m_contract_end_date_gt is not None:
            filter_params.append(
                f'oandMContractEndDate > "{oand_m_contract_end_date_gt}"'
            )
        if oand_m_contract_end_date_gte is not None:
            filter_params.append(
                f'oandMContractEndDate >= "{oand_m_contract_end_date_gte}"'
            )
        filter_params.append(list_to_filter("primaryOwner", primary_owner))
        filter_params.append(list_to_filter("primaryOwnerShare", primary_owner_share))
        filter_params.append(list_to_filter("otherOwner", other_owner))
        filter_params.append(list_to_filter("legacyOwner", legacy_owner))
        filter_params.append(
            list_to_filter("cCUSProjectEORPresent", c_cus_project_eor_present)
        )
        filter_params.append(
            list_to_filter("cCUSProjectOfftakerEOR", c_cus_project_offtaker_eor)
        )
        filter_params.append(list_to_filter("createdTime", created_time))
        if created_time_lt is not None:
            filter_params.append(f'createdTime < "{created_time_lt}"')
        if created_time_lte is not None:
            filter_params.append(f'createdTime <= "{created_time_lte}"')
        if created_time_gt is not None:
            filter_params.append(f'createdTime > "{created_time_gt}"')
        if created_time_gte is not None:
            filter_params.append(f'createdTime >= "{created_time_gte}"')
        filter_params.append(list_to_filter("modifiedTime", modified_time))
        if modified_time_lt is not None:
            filter_params.append(f'modifiedTime < "{modified_time_lt}"')
        if modified_time_lte is not None:
            filter_params.append(f'modifiedTime <= "{modified_time_lte}"')
        if modified_time_gt is not None:
            filter_params.append(f'modifiedTime > "{modified_time_gt}"')
        if modified_time_gte is not None:
            filter_params.append(f'modifiedTime >= "{modified_time_gte}"')
        filter_params = [fp for fp in filter_params if fp != ""]
        if filter_exp is None:
            filter_exp = " AND ".join(filter_params)
        elif filter_params:
            filter_exp = " AND ".join(filter_params) + " AND (" + filter_exp + ")"
        params = {"page": page, "pageSize": page_size, "filter": filter_exp}
        return get_data(
            path="analytics/cet/projects/v1/ccus",
            params=params,
            df_fn=self._convert_to_df,
            raw=raw,
            paginate=paginate,
        )

    def get_tenders(
        self,
        *,
        record_id: Optional[Union[list[str], Series[str], str]] = None,
        technology: Optional[Union[list[str], Series[str], str]] = None,
        technology_major: Optional[Union[list[str], Series[str], str]] = None,
        is_hybrid_tender: Optional[Union[list[str], Series[str], str]] = None,
        tender_includes_storage: Optional[Union[list[str], Series[str], str]] = None,
        tender_jurisdiction: Optional[Union[list[str], Series[str], str]] = None,
        geography: Optional[Union[list[str], Series[str], str]] = None,
        iso_rto_region: Optional[Union[list[str], Series[str], str]] = None,
        region_minor: Optional[Union[list[str], Series[str], str]] = None,
        region_major: Optional[Union[list[str], Series[str], str]] = None,
        state_province: Optional[Union[list[str], Series[str], str]] = None,
        city_county: Optional[Union[list[str], Series[str], str]] = None,
        tender_status: Optional[Union[list[str], Series[str], str]] = None,
        offtake_renumeration_type: Optional[Union[list[str], Series[str], str]] = None,
        offtake_remuneration_type_major: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        tender_date_announced: Optional[date] = None,
        tender_date_announced_lt: Optional[date] = None,
        tender_date_announced_lte: Optional[date] = None,
        tender_date_announced_gt: Optional[date] = None,
        tender_date_announced_gte: Optional[date] = None,
        tender_date_opened: Optional[date] = None,
        tender_date_opened_lt: Optional[date] = None,
        tender_date_opened_lte: Optional[date] = None,
        tender_date_opened_gt: Optional[date] = None,
        tender_date_opened_gte: Optional[date] = None,
        tender_quarter_opened: Optional[Union[list[str], Series[str], str]] = None,
        tender_year_opened: Optional[Union[list[str], Series[str], str]] = None,
        tender_date_closed: Optional[date] = None,
        tender_date_closed_lt: Optional[date] = None,
        tender_date_closed_lte: Optional[date] = None,
        tender_date_closed_gt: Optional[date] = None,
        tender_date_closed_gte: Optional[date] = None,
        tender_year_closed: Optional[Union[list[str], Series[str], str]] = None,
        tender_project_date_online_deadline: Optional[date] = None,
        tender_project_date_online_deadline_lt: Optional[date] = None,
        tender_project_date_online_deadline_lte: Optional[date] = None,
        tender_project_date_online_deadline_gt: Optional[date] = None,
        tender_project_date_online_deadline_gte: Optional[date] = None,
        tender_project_year_online_deadline: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        tender_capacity_uom: Optional[Union[list[str], Series[str], str]] = None,
        tender_requested_capacity: Optional[Union[list[str], Series[str], str]] = None,
        tender_awarded_capacity: Optional[Union[list[str], Series[str], str]] = None,
        tender_winner_number: Optional[Union[list[str], Series[str], str]] = None,
        tender_avg_awarded_capacity_per_winner: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        tender_currency: Optional[Union[list[str], Series[str], str]] = None,
        tender_ceiling_price_per_m_wh: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        tender_floor_price_per_m_wh: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        tender_average_bid_price_per_m_wh: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        tender_max_bid_price_per_m_wh: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        tender_min_bid_price_per_m_wh: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        tender_implementation_agency: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        tender_participants: Optional[Union[list[str], Series[str], str]] = None,
        created_time: Optional[date] = None,
        created_time_lt: Optional[date] = None,
        created_time_lte: Optional[date] = None,
        created_time_gt: Optional[date] = None,
        created_time_gte: Optional[date] = None,
        modified_time: Optional[date] = None,
        modified_time_lt: Optional[date] = None,
        modified_time_lte: Optional[date] = None,
        modified_time_gt: Optional[date] = None,
        modified_time_gte: Optional[date] = None,
        filter_exp: Optional[str] = None,
        page: int = 1,
        page_size: int = 5000,
        raw: bool = False,
        paginate: bool = False,
    ) -> Union[DataFrame, Response]:
        """Get data from the tenders dataset (Projects Tenders).

        API containing data points relating to tenders for clean energy assets.

        Parameters
        ----------
        record_id: Optional[Union[list[str], Series[str], str]]
            A unique alphanumeric identifier assigned to each record using internal naming conventions. The format ensures consistency, deduplication, and cross-system integration. Each ID includes a team/source prefix (e.g., CET), a technology tag (e.g., ESS, WIND, PV), a concept label indicating asset type (e.g., PROJ for project, FAC for factory), and a sequential numeric code (e.g., CETPROJSMR8, CETESSFAC1194)
        technology: Optional[Union[list[str], Series[str], str]]
            The primary energy generation, storage, transmission, or conversion technology associated with the asset or facility.
        technology_major: Optional[Union[list[str], Series[str], str]]
            The top-level category representing the hierarchical parent of the specific technology. It provides a generalized classification of the asset's function within the energy system (e.g., power generation, energy storage, hydrogen production)
        is_hybrid_tender: Optional[Union[list[str], Series[str], str]]
            Indicates whether the tender involves a combination of technologies (e.g., solar and storage) or is limited to a single technology. Used to classify hybrid versus standalone procurement.
        tender_includes_storage: Optional[Union[list[str], Series[str], str]]
            Yes/No flag indicating whether the tender includes an energy storage component as part of the procurement.
        tender_jurisdiction: Optional[Union[list[str], Series[str], str]]
            Indicates the governing jurisdiction or authority level under which the tender is issued. Options include national government, state or provincial authority, transmission system operator (TSO), or company-level procurement.
        geography: Optional[Union[list[str], Series[str], str]]
            Official S&P Global Ontology classification for geography and regions
        iso_rto_region: Optional[Union[list[str], Series[str], str]]
            Indicates the Independent System Operator (ISO) or Regional Transmission Organization (RTO) jurisdiction the project falls under. Primarily used for U.S.-based projects to classify grid connectivity zones such as PJM, ERCOT, MISO, CAISO, etc. Enables transmission-level segmentation and regulatory analysis.
        region_minor: Optional[Union[list[str], Series[str], str]]
            Subregional grouping derived from Geography to enable structured aggregation and analysis. Examples: Southeast Asia, Central Europe, East Africa.
        region_major: Optional[Union[list[str], Series[str], str]]
            High-level macro-region associated with the Geography, used for global rollups and strategic segmentation. Examples: Asia Pacific, Europe, Middle East & Africa, Americas.
        state_province: Optional[Union[list[str], Series[str], str]]
            Name of the state, province, or equivalent first-level administrative division associated with the geography.
        city_county: Optional[Union[list[str], Series[str], str]]
            Name of the city, municipality, or county where the entity (e.g., factory, plant, project site) is located.
        tender_status: Optional[Union[list[str], Series[str], str]]
            Describes the operational state of the tender, such as whether it is active, concluded, paused, or cancelled.
        offtake_renumeration_type: Optional[Union[list[str], Series[str], str]]
            Specifies the contractual or policy-based mechanism through which the offtaker provides financial remuneration for the energy generated. Captures structures such as market-linked contracts, fixed-price schemes, and certificate-based instruments.
        offtake_remuneration_type_major: Optional[Union[list[str], Series[str], str]]
            High-level classification of the offtake remuneration structure. Groups detailed remuneration type mechanisms into broader categories.
        tender_date_announced: Optional[date]
            Calendar date on which the tender was first publicly announced or disclosed.
        tender_date_announced_lt: Optional[date]
            Filter records where tender date announced is less than the supplied date.
        tender_date_announced_lte: Optional[date]
            Filter records where tender date announced is less than or equal to the supplied date.
        tender_date_announced_gt: Optional[date]
            Filter records where tender date announced is greater than the supplied date.
        tender_date_announced_gte: Optional[date]
            Filter records where tender date announced is greater than or equal to the supplied date.
        tender_date_opened: Optional[date]
            Calendar date on which the tender was officially launched or first made public.
        tender_date_opened_lt: Optional[date]
            Filter records where tender date opened is less than the supplied date.
        tender_date_opened_lte: Optional[date]
            Filter records where tender date opened is less than or equal to the supplied date.
        tender_date_opened_gt: Optional[date]
            Filter records where tender date opened is greater than the supplied date.
        tender_date_opened_gte: Optional[date]
            Filter records where tender date opened is greater than or equal to the supplied date.
        tender_quarter_opened: Optional[Union[list[str], Series[str], str]]
            Calendar quarter in which the tender was officially launched or first made public.
        tender_year_opened: Optional[Union[list[str], Series[str], str]]
            Calendar year in which the tender was officially launched or first made public.
        tender_date_closed: Optional[date]
            Calendar date on which the tender submission window closed or final bids were accepted.
        tender_date_closed_lt: Optional[date]
            Filter records where tender date closed is less than the supplied date.
        tender_date_closed_lte: Optional[date]
            Filter records where tender date closed is less than or equal to the supplied date.
        tender_date_closed_gt: Optional[date]
            Filter records where tender date closed is greater than the supplied date.
        tender_date_closed_gte: Optional[date]
            Filter records where tender date closed is greater than or equal to the supplied date.
        tender_year_closed: Optional[Union[list[str], Series[str], str]]
            Calendar year in which the tender was officially launched or first made public.
        tender_project_date_online_deadline: Optional[date]
            Calendar date by which the project awarded under the tender is required to be commissioned or brought online, as specified in the tender terms.
        tender_project_date_online_deadline_lt: Optional[date]
            Filter records where tender project date online deadline is less than the supplied date.
        tender_project_date_online_deadline_lte: Optional[date]
            Filter records where tender project date online deadline is less than or equal to the supplied date.
        tender_project_date_online_deadline_gt: Optional[date]
            Filter records where tender project date online deadline is greater than the supplied date.
        tender_project_date_online_deadline_gte: Optional[date]
            Filter records where tender project date online deadline is greater than or equal to the supplied date.
        tender_project_year_online_deadline: Optional[Union[list[str], Series[str], str]]
            Calendar year by which the project awarded under the tender is required to be commissioned or brought online, as specified in the tender terms.
        tender_capacity_uom: Optional[Union[list[str], Series[str], str]]
            Unit of measurement for the capacity requested or awarded in the tender.
        tender_requested_capacity: Optional[Union[list[str], Series[str], str]]
            Total capacity requested or made available for bidding under the tender.
        tender_awarded_capacity: Optional[Union[list[str], Series[str], str]]
            Total capacity awarded across all winning bidders in the tender.
        tender_winner_number: Optional[Union[list[str], Series[str], str]]
            Total number of winning bidders selected under the tender.
        tender_avg_awarded_capacity_per_winner: Optional[Union[list[str], Series[str], str]]
            Average capacity awarded per winning bidder in the tender.
        tender_currency: Optional[Union[list[str], Series[str], str]]
            Currency in which all financial values related to the tender are denominated.
        tender_ceiling_price_per_m_wh: Optional[Union[list[str], Series[str], str]]
            Maximum allowable bid price set by the tendering authority, expressed in local currency per megawatt-hour (MWh).
        tender_floor_price_per_m_wh: Optional[Union[list[str], Series[str], str]]
            Minimum allowable bid price set by the tendering authority, expressed in local currency per megawatt-hour (MWh).
        tender_average_bid_price_per_m_wh: Optional[Union[list[str], Series[str], str]]
            Average of all eligible bid prices submitted in the tender, expressed in local currency per megawatt-hour (MWh).
        tender_max_bid_price_per_m_wh: Optional[Union[list[str], Series[str], str]]
            Highest valid bid price submitted in the tender, expressed in local currency per megawatt-hour (MWh).
        tender_min_bid_price_per_m_wh: Optional[Union[list[str], Series[str], str]]
            Lowest valid bid price submitted in the tender, expressed in local currency per megawatt-hour (MWh).
        tender_implementation_agency: Optional[Union[list[str], Series[str], str]]
            Name of the authority responsible for issuing and overseeing the tender, including central agencies, state bodies, or designated implementing entities.
        tender_participants: Optional[Union[list[str], Series[str], str]]
            List of all unique bidders that participated in the tender, irrespective of whether they were awarded capacity.
        created_time: Optional[date]
            Timestamp indicating when the factory record was first created in the system. Important for version tracking, internal audits, and source accountability.
        created_time_lt: Optional[date]
            Filter records where created time is less than the supplied date.
        created_time_lte: Optional[date]
            Filter records where created time is less than or equal to the supplied date.
        created_time_gt: Optional[date]
            Filter records where created time is greater than the supplied date.
        created_time_gte: Optional[date]
            Filter records where created time is greater than or equal to the supplied date.
        modified_time: Optional[date]
            Timestamp of the most recent update made to the factory record. Ensures traceability of changes.
        modified_time_lt: Optional[date]
            Filter records where modified time is less than the supplied date.
        modified_time_lte: Optional[date]
            Filter records where modified time is less than or equal to the supplied date.
        modified_time_gt: Optional[date]
            Filter records where modified time is greater than the supplied date.
        modified_time_gte: Optional[date]
            Filter records where modified time is greater than or equal to the supplied date.
        filter_exp: Optional[str]
            Optional filter expression appended to filters generated from the other arguments.
        page: int
            Page number to retrieve.
        page_size: int
            Maximum number of records to retrieve per page.
        raw: bool
            When True, return the raw requests Response instead of a DataFrame.
        paginate: bool
            When True, retrieve all available pages.

        Returns
        -------
        DataFrame or Response
            A normalized pandas DataFrame, or the raw response when ``raw=True``."""
        filter_params: list[str] = []
        filter_params.append(list_to_filter("recordID", record_id))
        filter_params.append(list_to_filter("technology", technology))
        filter_params.append(list_to_filter("technologyMajor", technology_major))
        filter_params.append(list_to_filter("isHybridTender", is_hybrid_tender))
        filter_params.append(
            list_to_filter("tenderIncludesStorage", tender_includes_storage)
        )
        filter_params.append(list_to_filter("tenderJurisdiction", tender_jurisdiction))
        filter_params.append(list_to_filter("geography", geography))
        filter_params.append(list_to_filter("isoRtoRegion", iso_rto_region))
        filter_params.append(list_to_filter("regionMinor", region_minor))
        filter_params.append(list_to_filter("regionMajor", region_major))
        filter_params.append(list_to_filter("stateProvince", state_province))
        filter_params.append(list_to_filter("cityCounty", city_county))
        filter_params.append(list_to_filter("tenderStatus", tender_status))
        filter_params.append(
            list_to_filter("offtakeRenumerationType", offtake_renumeration_type)
        )
        filter_params.append(
            list_to_filter(
                "offtakeRemunerationTypeMajor", offtake_remuneration_type_major
            )
        )
        filter_params.append(
            list_to_filter("tenderDateAnnounced", tender_date_announced)
        )
        if tender_date_announced_lt is not None:
            filter_params.append(f'tenderDateAnnounced < "{tender_date_announced_lt}"')
        if tender_date_announced_lte is not None:
            filter_params.append(
                f'tenderDateAnnounced <= "{tender_date_announced_lte}"'
            )
        if tender_date_announced_gt is not None:
            filter_params.append(f'tenderDateAnnounced > "{tender_date_announced_gt}"')
        if tender_date_announced_gte is not None:
            filter_params.append(
                f'tenderDateAnnounced >= "{tender_date_announced_gte}"'
            )
        filter_params.append(list_to_filter("tenderDateOpened", tender_date_opened))
        if tender_date_opened_lt is not None:
            filter_params.append(f'tenderDateOpened < "{tender_date_opened_lt}"')
        if tender_date_opened_lte is not None:
            filter_params.append(f'tenderDateOpened <= "{tender_date_opened_lte}"')
        if tender_date_opened_gt is not None:
            filter_params.append(f'tenderDateOpened > "{tender_date_opened_gt}"')
        if tender_date_opened_gte is not None:
            filter_params.append(f'tenderDateOpened >= "{tender_date_opened_gte}"')
        filter_params.append(
            list_to_filter("tenderQuarterOpened", tender_quarter_opened)
        )
        filter_params.append(list_to_filter("tenderYearOpened", tender_year_opened))
        filter_params.append(list_to_filter("tenderDateClosed", tender_date_closed))
        if tender_date_closed_lt is not None:
            filter_params.append(f'tenderDateClosed < "{tender_date_closed_lt}"')
        if tender_date_closed_lte is not None:
            filter_params.append(f'tenderDateClosed <= "{tender_date_closed_lte}"')
        if tender_date_closed_gt is not None:
            filter_params.append(f'tenderDateClosed > "{tender_date_closed_gt}"')
        if tender_date_closed_gte is not None:
            filter_params.append(f'tenderDateClosed >= "{tender_date_closed_gte}"')
        filter_params.append(list_to_filter("tenderYearClosed", tender_year_closed))
        filter_params.append(
            list_to_filter(
                "tenderProjectDateOnlineDeadline", tender_project_date_online_deadline
            )
        )
        if tender_project_date_online_deadline_lt is not None:
            filter_params.append(
                f'tenderProjectDateOnlineDeadline < "{tender_project_date_online_deadline_lt}"'
            )
        if tender_project_date_online_deadline_lte is not None:
            filter_params.append(
                f'tenderProjectDateOnlineDeadline <= "{tender_project_date_online_deadline_lte}"'
            )
        if tender_project_date_online_deadline_gt is not None:
            filter_params.append(
                f'tenderProjectDateOnlineDeadline > "{tender_project_date_online_deadline_gt}"'
            )
        if tender_project_date_online_deadline_gte is not None:
            filter_params.append(
                f'tenderProjectDateOnlineDeadline >= "{tender_project_date_online_deadline_gte}"'
            )
        filter_params.append(
            list_to_filter(
                "tenderProjectYearOnlineDeadline", tender_project_year_online_deadline
            )
        )
        filter_params.append(list_to_filter("tenderCapacityUOM", tender_capacity_uom))
        filter_params.append(
            list_to_filter("tenderRequestedCapacity", tender_requested_capacity)
        )
        filter_params.append(
            list_to_filter("tenderAwardedCapacity", tender_awarded_capacity)
        )
        filter_params.append(list_to_filter("tenderWinnerNumber", tender_winner_number))
        filter_params.append(
            list_to_filter(
                "tenderAvgAwardedCapacityPerWinner",
                tender_avg_awarded_capacity_per_winner,
            )
        )
        filter_params.append(list_to_filter("tenderCurrency", tender_currency))
        filter_params.append(
            list_to_filter("tenderCeilingPricePerMWh", tender_ceiling_price_per_m_wh)
        )
        filter_params.append(
            list_to_filter("tenderFloorPricePerMWh", tender_floor_price_per_m_wh)
        )
        filter_params.append(
            list_to_filter(
                "tenderAverageBidPricePerMWh", tender_average_bid_price_per_m_wh
            )
        )
        filter_params.append(
            list_to_filter("tenderMaxBidPricePerMWh", tender_max_bid_price_per_m_wh)
        )
        filter_params.append(
            list_to_filter("tenderMinBidPricePerMWh", tender_min_bid_price_per_m_wh)
        )
        filter_params.append(
            list_to_filter("tenderImplementationAgency", tender_implementation_agency)
        )
        filter_params.append(list_to_filter("tenderParticipants", tender_participants))
        filter_params.append(list_to_filter("createdTime", created_time))
        if created_time_lt is not None:
            filter_params.append(f'createdTime < "{created_time_lt}"')
        if created_time_lte is not None:
            filter_params.append(f'createdTime <= "{created_time_lte}"')
        if created_time_gt is not None:
            filter_params.append(f'createdTime > "{created_time_gt}"')
        if created_time_gte is not None:
            filter_params.append(f'createdTime >= "{created_time_gte}"')
        filter_params.append(list_to_filter("modifiedTime", modified_time))
        if modified_time_lt is not None:
            filter_params.append(f'modifiedTime < "{modified_time_lt}"')
        if modified_time_lte is not None:
            filter_params.append(f'modifiedTime <= "{modified_time_lte}"')
        if modified_time_gt is not None:
            filter_params.append(f'modifiedTime > "{modified_time_gt}"')
        if modified_time_gte is not None:
            filter_params.append(f'modifiedTime >= "{modified_time_gte}"')
        filter_params = [fp for fp in filter_params if fp != ""]
        if filter_exp is None:
            filter_exp = " AND ".join(filter_params)
        elif filter_params:
            filter_exp = " AND ".join(filter_params) + " AND (" + filter_exp + ")"
        params = {"page": page, "pageSize": page_size, "filter": filter_exp}
        return get_data(
            path="analytics/cet/projects/v1/tenders",
            params=params,
            df_fn=self._convert_to_df,
            raw=raw,
            paginate=paginate,
        )

    def get_offtake_contracts(
        self,
        *,
        record_id: Optional[Union[list[str], Series[str], str]] = None,
        technology: Optional[Union[list[str], Series[str], str]] = None,
        technology_major: Optional[Union[list[str], Series[str], str]] = None,
        offtake_renumeration_type: Optional[Union[list[str], Series[str], str]] = None,
        offtake_remuneration_type_major: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        offtake_agreement_tendered: Optional[Union[list[str], Series[str], str]] = None,
        tender_name: Optional[Union[list[str], Series[str], str]] = None,
        geography: Optional[Union[list[str], Series[str], str]] = None,
        iso_rto_region: Optional[Union[list[str], Series[str], str]] = None,
        region_minor: Optional[Union[list[str], Series[str], str]] = None,
        region_major: Optional[Union[list[str], Series[str], str]] = None,
        state_province: Optional[Union[list[str], Series[str], str]] = None,
        city_county: Optional[Union[list[str], Series[str], str]] = None,
        offtake_contract_sign_date: Optional[date] = None,
        offtake_contract_sign_date_lt: Optional[date] = None,
        offtake_contract_sign_date_lte: Optional[date] = None,
        offtake_contract_sign_date_gt: Optional[date] = None,
        offtake_contract_sign_date_gte: Optional[date] = None,
        offtake_contract_sign_quarter: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        offtake_contract_sign_year: Optional[Union[list[str], Series[str], str]] = None,
        offtake_contract_duration_year: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        offtake_contract_end_date: Optional[date] = None,
        offtake_contract_end_date_lt: Optional[date] = None,
        offtake_contract_end_date_lte: Optional[date] = None,
        offtake_contract_end_date_gt: Optional[date] = None,
        offtake_contract_end_date_gte: Optional[date] = None,
        offtake_contract_end_year: Optional[Union[list[str], Series[str], str]] = None,
        offtake_capacity_uom_proxy: Optional[Union[list[str], Series[str], str]] = None,
        offtake_capacity_uom: Optional[Union[list[str], Series[str], str]] = None,
        offtake_capacity_contracted: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        offtake_currency: Optional[Union[list[str], Series[str], str]] = None,
        offtake_contract_price: Optional[Union[list[str], Series[str], str]] = None,
        offtaker_type: Optional[Union[list[str], Series[str], str]] = None,
        offtaker: Optional[Union[list[str], Series[str], str]] = None,
        created_time: Optional[date] = None,
        created_time_lt: Optional[date] = None,
        created_time_lte: Optional[date] = None,
        created_time_gt: Optional[date] = None,
        created_time_gte: Optional[date] = None,
        modified_time: Optional[date] = None,
        modified_time_lt: Optional[date] = None,
        modified_time_lte: Optional[date] = None,
        modified_time_gt: Optional[date] = None,
        modified_time_gte: Optional[date] = None,
        filter_exp: Optional[str] = None,
        page: int = 1,
        page_size: int = 5000,
        raw: bool = False,
        paginate: bool = False,
    ) -> Union[DataFrame, Response]:
        """Get data from the offtake-contracts dataset (Projects Offtake Contracts).

        API containing data points relating to offtake agreements for clean energy assets.

        Parameters
        ----------
        record_id: Optional[Union[list[str], Series[str], str]]
            A unique alphanumeric identifier assigned to each record using internal naming conventions. The format ensures consistency, deduplication, and cross-system integration. Each ID includes a team/source prefix (e.g., CET), a technology tag (e.g., ESS, WIND, PV), a concept label indicating asset type (e.g., PROJ for project, FAC for factory), and a sequential numeric code (e.g., CETPROJSMR8, CETESSFAC1194)
        technology: Optional[Union[list[str], Series[str], str]]
            The primary energy generation, storage, transmission, or conversion technology associated with the asset or facility.
        technology_major: Optional[Union[list[str], Series[str], str]]
            The top-level category representing the hierarchical parent of the specific technology. It provides a generalized classification of the asset's function within the energy system (e.g., power generation, energy storage, hydrogen production)
        offtake_renumeration_type: Optional[Union[list[str], Series[str], str]]
            Specifies the contractual or policy-based mechanism through which the offtaker provides financial remuneration for the energy generated. Captures structures such as market-linked contracts, fixed-price schemes, and certificate-based instruments.
        offtake_remuneration_type_major: Optional[Union[list[str], Series[str], str]]
            High-level classification of the offtake remuneration structure. Groups detailed remuneration type mechanisms into broader categories.
        offtake_agreement_tendered: Optional[Union[list[str], Series[str], str]]
            Binary (yes/no) field specifying whether the announced offtake agreement has been tendered
        tender_name: Optional[Union[list[str], Series[str], str]]
            Name of the tender associated with the project.
        geography: Optional[Union[list[str], Series[str], str]]
            Official S&P Global Ontology classification for geography and regions
        iso_rto_region: Optional[Union[list[str], Series[str], str]]
            Indicates the Independent System Operator (ISO) or Regional Transmission Organization (RTO) jurisdiction the project falls under. Primarily used for U.S.-based projects to classify grid connectivity zones such as PJM, ERCOT, MISO, CAISO, etc. Enables transmission-level segmentation and regulatory analysis.
        region_minor: Optional[Union[list[str], Series[str], str]]
            Subregional grouping derived from Geography to enable structured aggregation and analysis. Examples: Southeast Asia, Central Europe, East Africa.
        region_major: Optional[Union[list[str], Series[str], str]]
            High-level macro-region associated with the Geography, used for global rollups and strategic segmentation. Examples: Asia Pacific, Europe, Middle East & Africa, Americas.
        state_province: Optional[Union[list[str], Series[str], str]]
            Name of the state, province, or equivalent first-level administrative division associated with the geography.
        city_county: Optional[Union[list[str], Series[str], str]]
            Name of the city, municipality, or county where the entity (e.g., factory, plant, project site) is located.
        offtake_contract_sign_date: Optional[date]
            Full date for when the contract was publicly announced to have been signed
        offtake_contract_sign_date_lt: Optional[date]
            Filter records where offtake contract sign date is less than the supplied date.
        offtake_contract_sign_date_lte: Optional[date]
            Filter records where offtake contract sign date is less than or equal to the supplied date.
        offtake_contract_sign_date_gt: Optional[date]
            Filter records where offtake contract sign date is greater than the supplied date.
        offtake_contract_sign_date_gte: Optional[date]
            Filter records where offtake contract sign date is greater than or equal to the supplied date.
        offtake_contract_sign_quarter: Optional[Union[list[str], Series[str], str]]
            Indicates which quarter of the calendar year the contract was publicly announced to have been signed
        offtake_contract_sign_year: Optional[Union[list[str], Series[str], str]]
            Indicates the calendar year the contract was publicly announced to have been signed
        offtake_contract_duration_year: Optional[Union[list[str], Series[str], str]]
            Duration of offtake agreement in years
        offtake_contract_end_date: Optional[date]
            Full date for when the contract is due to finish
        offtake_contract_end_date_lt: Optional[date]
            Filter records where offtake contract end date is less than the supplied date.
        offtake_contract_end_date_lte: Optional[date]
            Filter records where offtake contract end date is less than or equal to the supplied date.
        offtake_contract_end_date_gt: Optional[date]
            Filter records where offtake contract end date is greater than the supplied date.
        offtake_contract_end_date_gte: Optional[date]
            Filter records where offtake contract end date is greater than or equal to the supplied date.
        offtake_contract_end_year: Optional[Union[list[str], Series[str], str]]
            Calendar year for when the contract is due to finish
        offtake_capacity_uom_proxy: Optional[Union[list[str], Series[str], str]]
            Temporary input field for unit of measure for offtake capacity during migration before mapping to a reference field.
        offtake_capacity_uom: Optional[Union[list[str], Series[str], str]]
            The unit of measure (UOM) used to express the capacity of the offtake deal
        offtake_capacity_contracted: Optional[Union[list[str], Series[str], str]]
            Binary (yes/no) field specifying whether the announced offtake agreement has been finalised
        offtake_currency: Optional[Union[list[str], Series[str], str]]
            Lookup of PLEOOfftakeCurrency
        offtake_contract_price: Optional[Union[list[str], Series[str], str]]
            Price specified for offtake agreement in currency specified in PLEOOfftakeCurrency
        offtaker_type: Optional[Union[list[str], Series[str], str]]
            Single select field specifying the type of company or entity that is the offtaker of hydrogen or derivative. Examples include Corporate, public and utility
        offtaker: Optional[Union[list[str], Series[str], str]]
            Name of the company or entity purchasing electricity or clean energy products under the offtake agreement. May act as an end user, trader, aggregator, or intermediary.
        created_time: Optional[date]
            Timestamp indicating when the factory record was first created in the system. Important for version tracking, internal audits, and source accountability.
        created_time_lt: Optional[date]
            Filter records where created time is less than the supplied date.
        created_time_lte: Optional[date]
            Filter records where created time is less than or equal to the supplied date.
        created_time_gt: Optional[date]
            Filter records where created time is greater than the supplied date.
        created_time_gte: Optional[date]
            Filter records where created time is greater than or equal to the supplied date.
        modified_time: Optional[date]
            Timestamp of the most recent update made to the factory record. Ensures traceability of changes.
        modified_time_lt: Optional[date]
            Filter records where modified time is less than the supplied date.
        modified_time_lte: Optional[date]
            Filter records where modified time is less than or equal to the supplied date.
        modified_time_gt: Optional[date]
            Filter records where modified time is greater than the supplied date.
        modified_time_gte: Optional[date]
            Filter records where modified time is greater than or equal to the supplied date.
        filter_exp: Optional[str]
            Optional filter expression appended to filters generated from the other arguments.
        page: int
            Page number to retrieve.
        page_size: int
            Maximum number of records to retrieve per page.
        raw: bool
            When True, return the raw requests Response instead of a DataFrame.
        paginate: bool
            When True, retrieve all available pages.

        Returns
        -------
        DataFrame or Response
            A normalized pandas DataFrame, or the raw response when ``raw=True``."""
        filter_params: list[str] = []
        filter_params.append(list_to_filter("recordID", record_id))
        filter_params.append(list_to_filter("technology", technology))
        filter_params.append(list_to_filter("technologyMajor", technology_major))
        filter_params.append(
            list_to_filter("offtakeRenumerationType", offtake_renumeration_type)
        )
        filter_params.append(
            list_to_filter(
                "offtakeRemunerationTypeMajor", offtake_remuneration_type_major
            )
        )
        filter_params.append(
            list_to_filter("offtakeAgreementTendered", offtake_agreement_tendered)
        )
        filter_params.append(list_to_filter("tenderName", tender_name))
        filter_params.append(list_to_filter("geography", geography))
        filter_params.append(list_to_filter("isoRtoRegion", iso_rto_region))
        filter_params.append(list_to_filter("regionMinor", region_minor))
        filter_params.append(list_to_filter("regionMajor", region_major))
        filter_params.append(list_to_filter("stateProvince", state_province))
        filter_params.append(list_to_filter("cityCounty", city_county))
        filter_params.append(
            list_to_filter("offtakeContractSignDate", offtake_contract_sign_date)
        )
        if offtake_contract_sign_date_lt is not None:
            filter_params.append(
                f'offtakeContractSignDate < "{offtake_contract_sign_date_lt}"'
            )
        if offtake_contract_sign_date_lte is not None:
            filter_params.append(
                f'offtakeContractSignDate <= "{offtake_contract_sign_date_lte}"'
            )
        if offtake_contract_sign_date_gt is not None:
            filter_params.append(
                f'offtakeContractSignDate > "{offtake_contract_sign_date_gt}"'
            )
        if offtake_contract_sign_date_gte is not None:
            filter_params.append(
                f'offtakeContractSignDate >= "{offtake_contract_sign_date_gte}"'
            )
        filter_params.append(
            list_to_filter("offtakeContractSignQuarter", offtake_contract_sign_quarter)
        )
        filter_params.append(
            list_to_filter("offtakeContractSignYear", offtake_contract_sign_year)
        )
        filter_params.append(
            list_to_filter(
                "offtakeContractDurationYear", offtake_contract_duration_year
            )
        )
        filter_params.append(
            list_to_filter("offtakeContractEndDate", offtake_contract_end_date)
        )
        if offtake_contract_end_date_lt is not None:
            filter_params.append(
                f'offtakeContractEndDate < "{offtake_contract_end_date_lt}"'
            )
        if offtake_contract_end_date_lte is not None:
            filter_params.append(
                f'offtakeContractEndDate <= "{offtake_contract_end_date_lte}"'
            )
        if offtake_contract_end_date_gt is not None:
            filter_params.append(
                f'offtakeContractEndDate > "{offtake_contract_end_date_gt}"'
            )
        if offtake_contract_end_date_gte is not None:
            filter_params.append(
                f'offtakeContractEndDate >= "{offtake_contract_end_date_gte}"'
            )
        filter_params.append(
            list_to_filter("offtakeContractEndYear", offtake_contract_end_year)
        )
        filter_params.append(
            list_to_filter("offtakeCapacityUOMProxy", offtake_capacity_uom_proxy)
        )
        filter_params.append(list_to_filter("offtakeCapacityUOM", offtake_capacity_uom))
        filter_params.append(
            list_to_filter("offtakeCapacityContracted", offtake_capacity_contracted)
        )
        filter_params.append(list_to_filter("offtakeCurrency", offtake_currency))
        filter_params.append(
            list_to_filter("offtakeContractPrice", offtake_contract_price)
        )
        filter_params.append(list_to_filter("offtakerType", offtaker_type))
        filter_params.append(list_to_filter("offtaker", offtaker))
        filter_params.append(list_to_filter("createdTime", created_time))
        if created_time_lt is not None:
            filter_params.append(f'createdTime < "{created_time_lt}"')
        if created_time_lte is not None:
            filter_params.append(f'createdTime <= "{created_time_lte}"')
        if created_time_gt is not None:
            filter_params.append(f'createdTime > "{created_time_gt}"')
        if created_time_gte is not None:
            filter_params.append(f'createdTime >= "{created_time_gte}"')
        filter_params.append(list_to_filter("modifiedTime", modified_time))
        if modified_time_lt is not None:
            filter_params.append(f'modifiedTime < "{modified_time_lt}"')
        if modified_time_lte is not None:
            filter_params.append(f'modifiedTime <= "{modified_time_lte}"')
        if modified_time_gt is not None:
            filter_params.append(f'modifiedTime > "{modified_time_gt}"')
        if modified_time_gte is not None:
            filter_params.append(f'modifiedTime >= "{modified_time_gte}"')
        filter_params = [fp for fp in filter_params if fp != ""]
        if filter_exp is None:
            filter_exp = " AND ".join(filter_params)
        elif filter_params:
            filter_exp = " AND ".join(filter_params) + " AND (" + filter_exp + ")"
        params = {"page": page, "pageSize": page_size, "filter": filter_exp}
        return get_data(
            path="analytics/cet/projects/v1/offtake-contracts",
            params=params,
            df_fn=self._convert_to_df,
            raw=raw,
            paginate=paginate,
        )

    def get_hydrogen(
        self,
        *,
        project_name: Optional[Union[list[str], Series[str], str]] = None,
        project_name_native: Optional[Union[list[str], Series[str], str]] = None,
        project_phase: Optional[Union[list[str], Series[str], str]] = None,
        project_name_full: Optional[Union[list[str], Series[str], str]] = None,
        record_id: Optional[Union[list[str], Series[str], str]] = None,
        technology: Optional[Union[list[str], Series[str], str]] = None,
        technology_major: Optional[Union[list[str], Series[str], str]] = None,
        technologies_present: Optional[Union[list[str], Series[str], str]] = None,
        is_hybrid_project: Optional[Union[list[str], Series[str], str]] = None,
        tender_name: Optional[Union[list[str], Series[str], str]] = None,
        is_tendered_project: Optional[Union[list[str], Series[str], str]] = None,
        geography: Optional[Union[list[str], Series[str], str]] = None,
        iso_rto_region: Optional[Union[list[str], Series[str], str]] = None,
        region_minor: Optional[Union[list[str], Series[str], str]] = None,
        region_major: Optional[Union[list[str], Series[str], str]] = None,
        state_province: Optional[Union[list[str], Series[str], str]] = None,
        city_county: Optional[Union[list[str], Series[str], str]] = None,
        latitude: Optional[Union[list[str], Series[str], str]] = None,
        longitude: Optional[Union[list[str], Series[str], str]] = None,
        project_status: Optional[Union[list[str], Series[str], str]] = None,
        project_status_major: Optional[Union[list[str], Series[str], str]] = None,
        project_h2_capacity_uom: Optional[Union[list[str], Series[str], str]] = None,
        h2_project_output_capacity_per_year: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        h2_project_hydrogen_production_per_year: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        project_electrolyzer_capacity_uom: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        h2_project_electrolyzer_capacity: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        date_announced: Optional[date] = None,
        date_announced_lt: Optional[date] = None,
        date_announced_lte: Optional[date] = None,
        date_announced_gt: Optional[date] = None,
        date_announced_gte: Optional[date] = None,
        year_announced: Optional[Union[list[str], Series[str], str]] = None,
        date_permitting_completion: Optional[date] = None,
        date_permitting_completion_lt: Optional[date] = None,
        date_permitting_completion_lte: Optional[date] = None,
        date_permitting_completion_gt: Optional[date] = None,
        date_permitting_completion_gte: Optional[date] = None,
        date_financed: Optional[date] = None,
        date_financed_lt: Optional[date] = None,
        date_financed_lte: Optional[date] = None,
        date_financed_gt: Optional[date] = None,
        date_financed_gte: Optional[date] = None,
        date_construction_estimated: Optional[date] = None,
        date_construction_estimated_lt: Optional[date] = None,
        date_construction_estimated_lte: Optional[date] = None,
        date_construction_estimated_gt: Optional[date] = None,
        date_construction_estimated_gte: Optional[date] = None,
        date_construction: Optional[date] = None,
        date_construction_lt: Optional[date] = None,
        date_construction_lte: Optional[date] = None,
        date_construction_gt: Optional[date] = None,
        date_construction_gte: Optional[date] = None,
        date_completed: Optional[date] = None,
        date_completed_lt: Optional[date] = None,
        date_completed_lte: Optional[date] = None,
        date_completed_gt: Optional[date] = None,
        date_completed_gte: Optional[date] = None,
        date_online: Optional[date] = None,
        date_online_lt: Optional[date] = None,
        date_online_lte: Optional[date] = None,
        date_online_gt: Optional[date] = None,
        date_online_gte: Optional[date] = None,
        year_online: Optional[Union[list[str], Series[str], str]] = None,
        date_offline: Optional[date] = None,
        date_offline_lt: Optional[date] = None,
        date_offline_lte: Optional[date] = None,
        date_offline_gt: Optional[date] = None,
        date_offline_gte: Optional[date] = None,
        year_offline: Optional[Union[list[str], Series[str], str]] = None,
        h2_project_hydrogen_technology: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        hydrogen_technology: Optional[Union[list[str], Series[str], str]] = None,
        h2_project_feedstock_energy_value: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        h2_project_wind_on_capacity_mw: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        h2_project_wind_of_capacity_mw: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        h2_project_pv_capacity_mw: Optional[Union[list[str], Series[str], str]] = None,
        h2_project_hydro_capacity_mw: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        h2_project_nuclear_capacity_mw: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        h2_project_other_renewables_capacity_mw: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        h2_project_total_renewable_capacity_mw: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        h2_project_ammonia_capacity_tpy: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        h2_project_ammonia_production_tpy: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        h2_project_methanol_capacity_tpy: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        h2_project_methanol_production_tpy: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        h2_output_product: Optional[Union[list[str], Series[str], str]] = None,
        h2_output_product_detail: Optional[Union[list[str], Series[str], str]] = None,
        h2_primary_end_use_sector: Optional[Union[list[str], Series[str], str]] = None,
        h2_primary_end_use_sector_detail: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        h2_secondary_end_use_sector: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        h2_secondary_end_use_sector_detail: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        h2_project_will_export: Optional[Union[list[str], Series[str], str]] = None,
        h2_project_export_product: Optional[Union[list[str], Series[str], str]] = None,
        h2_project_export_capacity_tpy: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        h2_project_derivative_export_capacity_tpy: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        h2_export_destination_geography: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        h2_project_liquifier_capacity_tpy: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        h2_project_co2_capture_tpy: Optional[Union[list[str], Series[str], str]] = None,
        investment_currency: Optional[Union[list[str], Series[str], str]] = None,
        investment_value_local_reported: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        investment_value: Optional[Union[list[str], Series[str], str]] = None,
        investment_usd_value: Optional[Union[list[str], Series[str], str]] = None,
        capex_support_scheme_name: Optional[Union[list[str], Series[str], str]] = None,
        has_capex_support: Optional[Union[list[str], Series[str], str]] = None,
        financing_currency: Optional[Union[list[str], Series[str], str]] = None,
        financing_value: Optional[Union[list[str], Series[str], str]] = None,
        financing_usd_value: Optional[Union[list[str], Series[str], str]] = None,
        financing_provider: Optional[Union[list[str], Series[str], str]] = None,
        funding_currency: Optional[Union[list[str], Series[str], str]] = None,
        funding_value: Optional[Union[list[str], Series[str], str]] = None,
        funding_usd_value: Optional[Union[list[str], Series[str], str]] = None,
        funding_provider: Optional[Union[list[str], Series[str], str]] = None,
        funding_scheme_detail: Optional[Union[list[str], Series[str], str]] = None,
        project_spv_company_name: Optional[Union[list[str], Series[str], str]] = None,
        developer: Optional[Union[list[str], Series[str], str]] = None,
        operator: Optional[Union[list[str], Series[str], str]] = None,
        epc_contractor_h2: Optional[Union[list[str], Series[str], str]] = None,
        feed_contractor: Optional[Union[list[str], Series[str], str]] = None,
        electrolyzer_supply_factory: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        electrolyzer_supply_factory_geography: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        electrolyzer_technology_geography: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        h2_project_electrolyzer_supplier: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        h2_project_power_infratructure_supplier: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        oand_m_contractor: Optional[Union[list[str], Series[str], str]] = None,
        oand_m_contract_start_date: Optional[date] = None,
        oand_m_contract_start_date_lt: Optional[date] = None,
        oand_m_contract_start_date_lte: Optional[date] = None,
        oand_m_contract_start_date_gt: Optional[date] = None,
        oand_m_contract_start_date_gte: Optional[date] = None,
        oand_m_duration_year: Optional[Union[list[str], Series[str], str]] = None,
        oand_m_contract_end_date: Optional[date] = None,
        oand_m_contract_end_date_lt: Optional[date] = None,
        oand_m_contract_end_date_lte: Optional[date] = None,
        oand_m_contract_end_date_gt: Optional[date] = None,
        oand_m_contract_end_date_gte: Optional[date] = None,
        primary_owner: Optional[Union[list[str], Series[str], str]] = None,
        primary_owner_share: Optional[Union[list[str], Series[str], str]] = None,
        other_owner: Optional[Union[list[str], Series[str], str]] = None,
        legacy_owner: Optional[Union[list[str], Series[str], str]] = None,
        offtake_name: Optional[Union[list[str], Series[str], str]] = None,
        offtaker: Optional[Union[list[str], Series[str], str]] = None,
        epc_contractor_ammonia: Optional[Union[list[str], Series[str], str]] = None,
        c_o2_end_use_detail: Optional[Union[list[str], Series[str], str]] = None,
        h2_project_carbon_intensity_kg_co2per_kg_h2: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        h2_project_is_grid_connected: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        h2_project_onsite_storage_capacity_ton: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        h2_project_ammonia_storage_capacity_ton: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        h2_project_battery_storage_capacity_m_wh: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        h2_project_waste_to_hydrogen_feedstock_detail: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        h2_project_water_source_detail: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        h2_project_heat_source_detail: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        h2_project_gas_consumption_tpy: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        h2_project_production_support_provider_detail: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        h2_project_production_support_scheme_detail: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        h2_project_production_support_value_local_per_kg_h2: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        production_support_currency: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        production_support_value_localper_kg: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        ammonia_end_use_detail: Optional[Union[list[str], Series[str], str]] = None,
        ammonia_plant_equipment_supplier: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        ammonia_operator: Optional[Union[list[str], Series[str], str]] = None,
        ammonia_primary_owner: Optional[Union[list[str], Series[str], str]] = None,
        ammonia_other_owner: Optional[Union[list[str], Series[str], str]] = None,
        ammonia_legacy_owner: Optional[Union[list[str], Series[str], str]] = None,
        created_time: Optional[date] = None,
        created_time_lt: Optional[date] = None,
        created_time_lte: Optional[date] = None,
        created_time_gt: Optional[date] = None,
        created_time_gte: Optional[date] = None,
        modified_time: Optional[date] = None,
        modified_time_lt: Optional[date] = None,
        modified_time_lte: Optional[date] = None,
        modified_time_gt: Optional[date] = None,
        modified_time_gte: Optional[date] = None,
        filter_exp: Optional[str] = None,
        page: int = 1,
        page_size: int = 5000,
        raw: bool = False,
        paginate: bool = False,
    ) -> Union[DataFrame, Response]:
        """Get data from the hydrogen dataset (Hydrogen Projects).

        Table of key data points relating to hydrogen production plants, including information on location, capacity, stakeholders, technology, status and more.

        Parameters
        ----------
        project_name: Optional[Union[list[str], Series[str], str]]
            Official or publicly known name of the project. Used for project-level tracking and correlation with asset databases.
        project_name_native: Optional[Union[list[str], Series[str], str]]
            Native or local-language version of the project name, if applicable. Supports regional context and enhances recognition in non-English-speaking markets.
        project_phase: Optional[Union[list[str], Series[str], str]]
            Indicates the specific stage or phase of the project’s development, such as Phase 1, Phase 2, Pilot, or Expansion. For instance it helps differentiate between multiple phases within a single wind farm or cluster.
        project_name_full: Optional[Union[list[str], Series[str], str]]
            Extended full name of the project created by amalgamating the project name with the project phase.
        record_id: Optional[Union[list[str], Series[str], str]]
            A unique alphanumeric identifier assigned to each record using internal naming conventions. The format ensures consistency, deduplication, and cross-system integration. Each ID includes a team/source prefix (e.g., CET), a technology tag (e.g., ESS, WIND, PV), a concept label indicating asset type (e.g., PROJ for project, FAC for factory), and a sequential numeric code (e.g., CETPROJSMR8, CETESSFAC1194)
        technology: Optional[Union[list[str], Series[str], str]]
            The primary energy generation, storage, transmission, or conversion technology associated with the asset or facility.
        technology_major: Optional[Union[list[str], Series[str], str]]
            The top-level category representing the hierarchical parent of the specific technology. It provides a generalized classification of the asset's function within the energy system (e.g., power generation, energy storage, hydrogen production)
        technologies_present: Optional[Union[list[str], Series[str], str]]
            Field listing all technologies deployed within the hybrid project (e.g., Wind, Solar, Energy Storage, Hydrogen). Enables multi-technology tracking and categorization.
        is_hybrid_project: Optional[Union[list[str], Series[str], str]]
            Binary flag (Yes/No) indicating whether the project integrates multiple technologies (e.g., wind-solar hybrid, wind-storage hybrid). Used to identify hybridization in project architecture.
        tender_name: Optional[Union[list[str], Series[str], str]]
            Name of the tender associated with the project.
        is_tendered_project: Optional[Union[list[str], Series[str], str]]
            Indicator of whether the project has gone through a formal tendering process.
        geography: Optional[Union[list[str], Series[str], str]]
            Official S&P Global Ontology classification for geography and regions
        iso_rto_region: Optional[Union[list[str], Series[str], str]]
            Indicates the Independent System Operator (ISO) or Regional Transmission Organization (RTO) jurisdiction the project falls under. Primarily used for U.S.-based projects to classify grid connectivity zones such as PJM, ERCOT, MISO, CAISO, etc. Enables transmission-level segmentation and regulatory analysis.
        region_minor: Optional[Union[list[str], Series[str], str]]
            Subregional grouping derived from Geography to enable structured aggregation and analysis. Examples: Southeast Asia, Central Europe, East Africa.
        region_major: Optional[Union[list[str], Series[str], str]]
            High-level macro-region associated with the Geography, used for global rollups and strategic segmentation. Examples: Asia Pacific, Europe, Middle East & Africa, Americas.
        state_province: Optional[Union[list[str], Series[str], str]]
            Name of the state, province, or equivalent first-level administrative division associated with the geography.
        city_county: Optional[Union[list[str], Series[str], str]]
            Name of the city, municipality, or county where the entity (e.g., factory, plant, project site) is located.
        latitude: Optional[Union[list[str], Series[str], str]]
            Latitude coordinate of the asset location, stored in decimal format.
        longitude: Optional[Union[list[str], Series[str], str]]
            Longitude coordinate of the factory location, stored in decimal format.
        project_status: Optional[Union[list[str], Series[str], str]]
            Granular lifecycle status of the project based on public disclosures or internal tracking. Values reflect specific development stages such as “Announced,” “Permitted,” “Under Construction,” “Operational,” or “Decommissioned.” Serves as the base for categorization into broader lifecycle groups.
        project_status_major: Optional[Union[list[str], Series[str], str]]
            Standardized parent category that groups granular project statuses into broader lifecycle stages such as “Planned,” “Construction,” “Operating,” or “Retired.” Used for simplified filtering and high-level comparison across technologies and geographies.
        project_h2_capacity_uom: Optional[Union[list[str], Series[str], str]]
            Electrolyzer capacity specified from list of official S&P Global Ontology classification for unit of measure (UOM)
        h2_project_output_capacity_per_year: Optional[Union[list[str], Series[str], str]]
            Installed or planned output capacity in tonnes per year hydrogen. Returns H2ProjectOutputCapacityPerYearReported if there is a value or calculates from H2ProjectElectrolyzerCapacityReported or H2ProjectOutputCapacityNM3PerHourReported
        h2_project_hydrogen_production_per_year: Optional[Union[list[str], Series[str], str]]
            Calculation of hydrogen production per year in metric tonnes. Is derived from H2ProjectHydrogenProductionPerYear and H2ProjectFeestockEnergyCapacityFactorMin
        project_electrolyzer_capacity_uom: Optional[Union[list[str], Series[str], str]]
            Unit of measurement for the electrolyzer capacity of the hydrogen project.
        h2_project_electrolyzer_capacity: Optional[Union[list[str], Series[str], str]]
            Calculated electrolyzer capacity of the project if the electrolyzer flag specifies yes. If H2ProjectElectrolyzerCapacityReported this is returned but if not then this is calculated either from H2ProjectOutputCapacityPerYearReported or H2ProjectOutputCapacityNM3PerHourReported
        date_announced: Optional[date]
            Full date when the entity (e.g., factory, asset, equipment supply contract, or project) was publicly announced or disclosed by a stakeholder. (DD/MM/YYYY)
        date_announced_lt: Optional[date]
            Filter records where date announced is less than the supplied date.
        date_announced_lte: Optional[date]
            Filter records where date announced is less than or equal to the supplied date.
        date_announced_gt: Optional[date]
            Filter records where date announced is greater than the supplied date.
        date_announced_gte: Optional[date]
            Filter records where date announced is greater than or equal to the supplied date.
        year_announced: Optional[Union[list[str], Series[str], str]]
            Calendar year in which the entity (e.g., factory, asset, equipment supply contract, or project) was publicly announced. (YYYY)
        date_permitting_completion: Optional[date]
            Full date when the project completed all required permitting or regulatory approvals. Indicates regulatory readiness to proceed to financing or construction. (MM/DD/YYYY)
        date_permitting_completion_lt: Optional[date]
            Filter records where date permitting completion is less than the supplied date.
        date_permitting_completion_lte: Optional[date]
            Filter records where date permitting completion is less than or equal to the supplied date.
        date_permitting_completion_gt: Optional[date]
            Filter records where date permitting completion is greater than the supplied date.
        date_permitting_completion_gte: Optional[date]
            Filter records where date permitting completion is greater than or equal to the supplied date.
        date_financed: Optional[date]
            Full date when the project achieved financial close or secured binding financing commitments. Used to mark the start of execution phase. (MM/DD/YYYY)
        date_financed_lt: Optional[date]
            Filter records where date financed is less than the supplied date.
        date_financed_lte: Optional[date]
            Filter records where date financed is less than or equal to the supplied date.
        date_financed_gt: Optional[date]
            Filter records where date financed is greater than the supplied date.
        date_financed_gte: Optional[date]
            Filter records where date financed is greater than or equal to the supplied date.
        date_construction_estimated: Optional[date]
            Full date when construction or physical build-out of the entity (e.g., factory, asset, project) was originally targeted by the project developers (DD/MM/YYYY)
        date_construction_estimated_lt: Optional[date]
            Filter records where date construction estimated is less than the supplied date.
        date_construction_estimated_lte: Optional[date]
            Filter records where date construction estimated is less than or equal to the supplied date.
        date_construction_estimated_gt: Optional[date]
            Filter records where date construction estimated is greater than the supplied date.
        date_construction_estimated_gte: Optional[date]
            Filter records where date construction estimated is greater than or equal to the supplied date.
        date_construction: Optional[date]
            Full date when construction or physical build-out of the entity (e.g., factory, asset, project) commenced. Typically marks the start of civil works or infrastructure installation. (DD/MM/YYYY)
        date_construction_lt: Optional[date]
            Filter records where date construction is less than the supplied date.
        date_construction_lte: Optional[date]
            Filter records where date construction is less than or equal to the supplied date.
        date_construction_gt: Optional[date]
            Filter records where date construction is greater than the supplied date.
        date_construction_gte: Optional[date]
            Filter records where date construction is greater than or equal to the supplied date.
        date_completed: Optional[date]
            Full date when major construction activities for the project were completed. May precede grid interconnection or commissioning. (MM/DD/YYYY)
        date_completed_lt: Optional[date]
            Filter records where date completed is less than the supplied date.
        date_completed_lte: Optional[date]
            Filter records where date completed is less than or equal to the supplied date.
        date_completed_gt: Optional[date]
            Filter records where date completed is greater than the supplied date.
        date_completed_gte: Optional[date]
            Filter records where date completed is greater than or equal to the supplied date.
        date_online: Optional[date]
            Full date when the project was commissioned and began generating power or delivering product or equipment. Used to confirm the start date for commercial operations.
        date_online_lt: Optional[date]
            Filter records where date online is less than the supplied date.
        date_online_lte: Optional[date]
            Filter records where date online is less than or equal to the supplied date.
        date_online_gt: Optional[date]
            Filter records where date online is greater than the supplied date.
        date_online_gte: Optional[date]
            Filter records where date online is greater than or equal to the supplied date.
        year_online: Optional[Union[list[str], Series[str], str]]
            Calendar year in which the entity (e.g., factory, asset, project) became operational or entered into service. (YYYY)
        date_offline: Optional[date]
            Full date when the entity (e.g., factory, asset, project) ceased operations, was decommissioned, or formally retired. (DD/MM/YYYY)
        date_offline_lt: Optional[date]
            Filter records where date offline is less than the supplied date.
        date_offline_lte: Optional[date]
            Filter records where date offline is less than or equal to the supplied date.
        date_offline_gt: Optional[date]
            Filter records where date offline is greater than the supplied date.
        date_offline_gte: Optional[date]
            Filter records where date offline is greater than or equal to the supplied date.
        year_offline: Optional[Union[list[str], Series[str], str]]
            Calendar year in which the entity (e.g., factory, asset, project) ceased operations, was decommissioned, or formally retired. (YYYY)
        h2_project_hydrogen_technology: Optional[Union[list[str], Series[str], str]]
            Specifies the hydrogen production technology used at the project. Includes electrolysis-based, fossil-based, and other known or unknown production pathways, with or without carbon capture.
        hydrogen_technology: Optional[Union[list[str], Series[str], str]]
            Lookup field linked to H2ProjectHydrogenProductionTechnology
        h2_project_feedstock_energy_value: Optional[Union[list[str], Series[str], str]]
            Specifies the type of primary energy used to produce hydrogen at the project. Includes renewable, fossil-based, and mixed electricity sources depending on the hydrogen production pathway.
        h2_project_wind_on_capacity_mw: Optional[Union[list[str], Series[str], str]]
            Total installed or planned onshore wind capacity associated with producing hydrogen via electrolysis
        h2_project_wind_of_capacity_mw: Optional[Union[list[str], Series[str], str]]
            Total installed or planned offshore wind capacity associated with producing hydrogen via electrolysis
        h2_project_pv_capacity_mw: Optional[Union[list[str], Series[str], str]]
            Total installed or planned solar PV capacity associated with producing hydrogen via electrolysis
        h2_project_hydro_capacity_mw: Optional[Union[list[str], Series[str], str]]
            Total installed or planned hydro-electric capacity associated with producing hydrogen via electrolysis
        h2_project_nuclear_capacity_mw: Optional[Union[list[str], Series[str], str]]
            Total installed or planned nuclear power capacity associated with producing hydrogen via electrolysis
        h2_project_other_renewables_capacity_mw: Optional[Union[list[str], Series[str], str]]
            Total installed or planned capacity of renewable generation aside from offshore wind, onshore wind, solar PV or hydro. Can be used for announced renewable energy capacity associated with the project where the generation technology has not been specified
        h2_project_total_renewable_capacity_mw: Optional[Union[list[str], Series[str], str]]
            Total installed or planned renewable energy capacity associated with producing hydrogen via electrolysis
        h2_project_ammonia_capacity_tpy: Optional[Union[list[str], Series[str], str]]
            Planned annual ammonia capacity of the project in metric tonnes per year
        h2_project_ammonia_production_tpy: Optional[Union[list[str], Series[str], str]]
            Planned annual ammonia production of the project in metric tonnes per year. Derived from H2ProjectAmmoniaCapacity multiplied by H2ProjectFeestockEnergyCapacityFactorMin
        h2_project_methanol_capacity_tpy: Optional[Union[list[str], Series[str], str]]
            Total installed or planned capacity in metric tonnes per year for how methanol the project can produce or is planning to produce. Returns the value from H2ProjectMethanolCapacityTPYReported if this is present, or calculates from H2ProjectOutputCapacityPerYear
        h2_project_methanol_production_tpy: Optional[Union[list[str], Series[str], str]]
            Production in metric tonnes per of methanol. Calculated from H2ProjectMethanolCapacityTPY and H2ProjectFeestockEnergyCapacityFactorMin
        h2_output_product: Optional[Union[list[str], Series[str], str]]
            Specifies the primary product generated by the hydrogen project or facility. Includes hydrogen and hydrogen-derived carriers such as ammonia, methanol, or other conversion products.
        h2_output_product_detail: Optional[Union[list[str], Series[str], str]]
            Text string to specify details of the output product of the hydrogen production facility. E.g., fertiliser, specific chemicals, type of liquid fuel
        h2_primary_end_use_sector: Optional[Union[list[str], Series[str], str]]
            Indicates the primary application sector targeted by the project.
        h2_primary_end_use_sector_detail: Optional[Union[list[str], Series[str], str]]
            Indicates the details of the primary application sector targeted by the project.
        h2_secondary_end_use_sector: Optional[Union[list[str], Series[str], str]]
            Indicates the secondary application sectors targeted by the project
        h2_secondary_end_use_sector_detail: Optional[Union[list[str], Series[str], str]]
            Indicates the details of the secondary application sectors targeted by the project
        h2_project_will_export: Optional[Union[list[str], Series[str], str]]
            Binary (yes/no) flag for whether the project will export hydrogen or derivative output
        h2_project_export_product: Optional[Union[list[str], Series[str], str]]
            Specifies the product intended for export from the hydrogen project. Includes hydrogen or hydrogen-derived products such as ammonia, methanol, or other converted forms designated for international delivery.
        h2_project_export_capacity_tpy: Optional[Union[list[str], Series[str], str]]
            Calculation of export capacity of the project. Returns H2ProjectExportCapacityTPYReported if there is a value. If not, the value returned is calculated from H2ProjectDerivativeExportCapacityTPY and H2ProjectKgDerivativePerKgHydrogen
        h2_project_derivative_export_capacity_tpy: Optional[Union[list[str], Series[str], str]]
            Announced capacity of hydrogen derivative that will be produced by the project. Specified in metric tonnes per year
        h2_export_destination_geography: Optional[Union[list[str], Series[str], str]]
            Country that the project is targeting for exports once it has fully commissioned
        h2_project_liquifier_capacity_tpy: Optional[Union[list[str], Series[str], str]]
            Total installed or planned capacity in metric tonnes per year for how much hydrogen the project can liquefy
        h2_project_co2_capture_tpy: Optional[Union[list[str], Series[str], str]]
            Volume of carbon dioxide captured onsite at the project. Field calculated from H2ProjectCaptureIntensityKgCO2PerKgH2 and H2ProjectOutputCapacityPerYear
        investment_currency: Optional[Union[list[str], Series[str], str]]
            Reference to the official currency associated with the total investment value.
        investment_value_local_reported: Optional[Union[list[str], Series[str], str]]
            Total reported investment value associated with the entity, expressed in the designated investment currency. Represents capital expenditure for establishment, procurement, or expansion activities.
        investment_value: Optional[Union[list[str], Series[str], str]]
            Total investment value associated with the entity, expressed in the designated investment currency. Represents capital expenditure for establishment, procurement, or expansion activities.
        investment_usd_value: Optional[Union[list[str], Series[str], str]]
            Total investment value associated with the entity, expressed in the designated investment currency. Represents capital expenditure for establishment, procurement, or expansion activities.
        capex_support_scheme_name: Optional[Union[list[str], Series[str], str]]
            Name of the capital expenditure (CapEx) support scheme under which the project is funded or incentivized.
        has_capex_support: Optional[Union[list[str], Series[str], str]]
            Binary flag (Yes/No) indicating whether the project receives any capital expenditure (CAPEX) support
        financing_currency: Optional[Union[list[str], Series[str], str]]
            Reference to the official currency associated with the total investment value.
        financing_value: Optional[Union[list[str], Series[str], str]]
            Total financing value associated with the entity, expressed in the designated financing currency. Represents debt-based or repayable capital secured for construction, development, or procurement activities.
        financing_usd_value: Optional[Union[list[str], Series[str], str]]
            Total financing value associated with the entity, expressed in the designated financing currency. Represents debt-based or repayable capital secured for construction, development, or procurement activities.
        financing_provider: Optional[Union[list[str], Series[str], str]]
            Name of the company or financial institution providing financing for the entity (e.g., factory, port, or project). Represents a source of repayable capital such as loans, credit facilities, or structured finance instruments.
        funding_currency: Optional[Union[list[str], Series[str], str]]
            Reference to the official currency associated with the total funding value.
        funding_value: Optional[Union[list[str], Series[str], str]]
            Total funding value associated with the entity, expressed in the designated funding currency. Represents non-repayable capital received through grants, subsidies, or public programs that do not require financial return.
        funding_usd_value: Optional[Union[list[str], Series[str], str]]
            Total funding value associated with the entity, expressed in the designated funding currency. Represents non-repayable capital received through grants, subsidies, or public programs that do not require financial return.
        funding_provider: Optional[Union[list[str], Series[str], str]]
            Name of the organization or agency providing funding for the entity (e.g., factory, port, or project). Represents a source of non-repayable capital such as grants, subsidies, or public incentive programs.
        funding_scheme_detail: Optional[Union[list[str], Series[str], str]]
            Name of the scheme that has granted public funding for the entity (e.g., factory, port, or project)
        project_spv_company_name: Optional[Union[list[str], Series[str], str]]
            Name of the Special Purpose Vehicle (SPV) company established specifically for the development, ownership, or operation of the project. SPVs are commonly used for isolating project risks and facilitating financing structures.
        developer: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies responsible for developing the entity (e.g., project, factory, or asset). This field captures the entity that led or coordinated the development process.
        operator: Optional[Union[list[str], Series[str], str]]
            Name of the company responsible for operating the entity (e.g., factory, project, port). This entity oversees day-to-day management, execution, and operational activities.
        epc_contractor_h2: Optional[Union[list[str], Series[str], str]]
            Name of the Engineering, Procurement, and Construction (EPC) contractor responsible for executing the hydrogen project. This entity oversees turnkey delivery of the infrastructure.
        feed_contractor: Optional[Union[list[str], Series[str], str]]
            Name of the company or financial institution conducting the front-end engineering and design for the entity (e.g., factory, port, or project).
        electrolyzer_supply_factory: Optional[Union[list[str], Series[str], str]]
            Name of the factory that will be providing the electrolyzer to the project
        electrolyzer_supply_factory_geography: Optional[Union[list[str], Series[str], str]]
            Country location of the factory that will be providing the electrolyzer to the project
        electrolyzer_technology_geography: Optional[Union[list[str], Series[str], str]]
            Country origination of the electrolyzer technology that the project will be using. Can be different to the location of the electrolyzer factory
        h2_project_electrolyzer_supplier: Optional[Union[list[str], Series[str], str]]
            Name of the company or entity that is supplying the electrolyzer to the project
        h2_project_power_infratructure_supplier: Optional[Union[list[str], Series[str], str]]
            Company, entity or consortium that will be providing power to the electrolyzer project
        oand_m_contractor: Optional[Union[list[str], Series[str], str]]
            Name of the company responsible for operations and maintenance (O&M) of the project. This entity manages day-to-day functioning, repairs, and ongoing performance.
        oand_m_contract_start_date: Optional[date]
            Full date when the operations and maintenance contract is scheduled to begin or was initiated. Used to establish the operational responsibility timeline. (MM/DD/YYYY)
        oand_m_contract_start_date_lt: Optional[date]
            Filter records where oand m contract start date is less than the supplied date.
        oand_m_contract_start_date_lte: Optional[date]
            Filter records where oand m contract start date is less than or equal to the supplied date.
        oand_m_contract_start_date_gt: Optional[date]
            Filter records where oand m contract start date is greater than the supplied date.
        oand_m_contract_start_date_gte: Optional[date]
            Filter records where oand m contract start date is greater than or equal to the supplied date.
        oand_m_duration_year: Optional[Union[list[str], Series[str], str]]
            Duration (in years) of the operations and maintenance (O&M) contract.
        oand_m_contract_end_date: Optional[date]
            Full date when the operations and maintenance (O&M) contract is scheduled to end. Calculated by adding the duration in years to the contract start date. (MM/DD/YYYY)
        oand_m_contract_end_date_lt: Optional[date]
            Filter records where oand m contract end date is less than the supplied date.
        oand_m_contract_end_date_lte: Optional[date]
            Filter records where oand m contract end date is less than or equal to the supplied date.
        oand_m_contract_end_date_gt: Optional[date]
            Filter records where oand m contract end date is greater than the supplied date.
        oand_m_contract_end_date_gte: Optional[date]
            Filter records where oand m contract end date is greater than or equal to the supplied date.
        primary_owner: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies designated as the primary owner of the entity (e.g., factory, port, or project). This entity is allocated a share of the associated capacity and typically plays a lead role in development, operation, or strategic control.
        primary_owner_share: Optional[Union[list[str], Series[str], str]]
            Comma-separated numeric values indicating the ownership share (%) allocated to each primary owner of the entity (e.g., factory, port, or project). The order of values must match the order of primary owners listed. Field may be left blank if ownership is equally distributed or unknown.
        other_owner: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies identified as secondary owners or stakeholders in the entity (e.g., factory, port, or project). These entities do not receive any allocation of the associated capacity but may participate in development, financing, or shared control.
        legacy_owner: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies previously designated as owner(s) of the entity (e.g., factory, port, or project). Used to capture historical ownership information no longer active in the current period.
        offtake_name: Optional[Union[list[str], Series[str], str]]
            Name assigned to the offtake contract. Includes distinguishing details to uniquely identify the contract
        offtaker: Optional[Union[list[str], Series[str], str]]
            Name of the company or entity purchasing electricity or clean energy products under the offtake agreement. May act as an end user, trader, aggregator, or intermediary.
        epc_contractor_ammonia: Optional[Union[list[str], Series[str], str]]
            Name of the Engineering, Procurement, and Construction (EPC) contractor responsible for executing the ammonia part of the project. This entity oversees turnkey delivery of the infrastructure.
        c_o2_end_use_detail: Optional[Union[list[str], Series[str], str]]
            Indicates the application sector where byproduct CO2 will be be consumed
        h2_project_carbon_intensity_kg_co2per_kg_h2: Optional[Union[list[str], Series[str], str]]
            Announced or certified carbon intensity of the hydrogen or derivative produced at the project. The value is specified in kilogram of carbon dioxide per kilogram of hydrogen produced
        h2_project_is_grid_connected: Optional[Union[list[str], Series[str], str]]
            Binary (Yes/No) selection for if an electrolyzer project will be connected to the electricity grid
        h2_project_onsite_storage_capacity_ton: Optional[Union[list[str], Series[str], str]]
            Total installed or planned capacity of on-site hydrogen storage at the project
        h2_project_ammonia_storage_capacity_ton: Optional[Union[list[str], Series[str], str]]
            Planned onsite ammonia storage capacity at the project. Specified value represents maximum available capacity in metric tonnes per year
        h2_project_battery_storage_capacity_m_wh: Optional[Union[list[str], Series[str], str]]
            Planned battery storage capacity at the project in mega-watt hours
        h2_project_waste_to_hydrogen_feedstock_detail: Optional[Union[list[str], Series[str], str]]
            Details of waste feedstock that is supporting hydrogen production if H2ProjectHydrogenProductionTechnology is waste to hydrogen. Examples include used cooking oil, biomass
        h2_project_water_source_detail: Optional[Union[list[str], Series[str], str]]
            Specifies source of water that will be fed into the electrolyzer
        h2_project_heat_source_detail: Optional[Union[list[str], Series[str], str]]
            Details of heat source for hydrogen project
        h2_project_gas_consumption_tpy: Optional[Union[list[str], Series[str], str]]
            Natural gas consumption for projects based on steam-methane reforming or methane pyrolysis
        h2_project_production_support_provider_detail: Optional[Union[list[str], Series[str], str]]
            Public body or institution providing revenue support to the project once it has fully commissioned. Usually either a contract for difference scheme or a fixed subsidy per kilogram of production
        h2_project_production_support_scheme_detail: Optional[Union[list[str], Series[str], str]]
            Name of revenue support scheme that is managed by the public body or institution specified in ProjectProductionSupportProviderDetail
        h2_project_production_support_value_local_per_kg_h2: Optional[Union[list[str], Series[str], str]]
            Value of revenue support scheme in local currency per kilogram of hydrogen production
        production_support_currency: Optional[Union[list[str], Series[str], str]]
            Lookup of PLEOProductionSupportCurrency
        production_support_value_localper_kg: Optional[Union[list[str], Series[str], str]]
            Specifies amount of subsidy that a project is receiving once it is fully commissioned in local currency per kilogram of hydrogen equivalent
        ammonia_end_use_detail: Optional[Union[list[str], Series[str], str]]
            Indicates the details of the application sector targeted by the ammonia project
        ammonia_plant_equipment_supplier: Optional[Union[list[str], Series[str], str]]
            Name of the company supplying the ammonia equipment for the project. Represents the main technology provider.
        ammonia_operator: Optional[Union[list[str], Series[str], str]]
            Name of the company responsible for operating the ammonia entity (e.g., factory, project, port). This entity oversees day-to-day management, execution, and operational activities.
        ammonia_primary_owner: Optional[Union[list[str], Series[str], str]]
            Name of the primary company responsible for operating the entity (e.g., factory, project, port). This entity oversees day-to-day management, execution, and operational activities.
        ammonia_other_owner: Optional[Union[list[str], Series[str], str]]
            Name of additional companies or group of companies designated as owner(s) of the ammonia entity (e.g., factory, port, or project).
        ammonia_legacy_owner: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies previously designated as owner(s) of the ammonia entity (e.g., factory, port, or project). Used to capture historical ownership information no longer active in the current period.
        created_time: Optional[date]
            Timestamp indicating when the factory record was first created in the system. Important for version tracking, internal audits, and source accountability.
        created_time_lt: Optional[date]
            Filter records where created time is less than the supplied date.
        created_time_lte: Optional[date]
            Filter records where created time is less than or equal to the supplied date.
        created_time_gt: Optional[date]
            Filter records where created time is greater than the supplied date.
        created_time_gte: Optional[date]
            Filter records where created time is greater than or equal to the supplied date.
        modified_time: Optional[date]
            Timestamp of the most recent update made to the factory record. Ensures traceability of changes.
        modified_time_lt: Optional[date]
            Filter records where modified time is less than the supplied date.
        modified_time_lte: Optional[date]
            Filter records where modified time is less than or equal to the supplied date.
        modified_time_gt: Optional[date]
            Filter records where modified time is greater than the supplied date.
        modified_time_gte: Optional[date]
            Filter records where modified time is greater than or equal to the supplied date.
        filter_exp: Optional[str]
            Optional filter expression appended to filters generated from the other arguments.
        page: int
            Page number to retrieve.
        page_size: int
            Maximum number of records to retrieve per page.
        raw: bool
            When True, return the raw requests Response instead of a DataFrame.
        paginate: bool
            When True, retrieve all available pages.

        Returns
        -------
        DataFrame or Response
            A normalized pandas DataFrame, or the raw response when ``raw=True``."""
        filter_params: list[str] = []
        filter_params.append(list_to_filter("projectName", project_name))
        filter_params.append(list_to_filter("projectNameNative", project_name_native))
        filter_params.append(list_to_filter("projectPhase", project_phase))
        filter_params.append(list_to_filter("projectNameFull", project_name_full))
        filter_params.append(list_to_filter("recordID", record_id))
        filter_params.append(list_to_filter("technology", technology))
        filter_params.append(list_to_filter("technologyMajor", technology_major))
        filter_params.append(
            list_to_filter("technologiesPresent", technologies_present)
        )
        filter_params.append(list_to_filter("isHybridProject", is_hybrid_project))
        filter_params.append(list_to_filter("tenderName", tender_name))
        filter_params.append(list_to_filter("isTenderedProject", is_tendered_project))
        filter_params.append(list_to_filter("geography", geography))
        filter_params.append(list_to_filter("isoRtoRegion", iso_rto_region))
        filter_params.append(list_to_filter("regionMinor", region_minor))
        filter_params.append(list_to_filter("regionMajor", region_major))
        filter_params.append(list_to_filter("stateProvince", state_province))
        filter_params.append(list_to_filter("cityCounty", city_county))
        filter_params.append(list_to_filter("latitude", latitude))
        filter_params.append(list_to_filter("longitude", longitude))
        filter_params.append(list_to_filter("projectStatus", project_status))
        filter_params.append(list_to_filter("projectStatusMajor", project_status_major))
        filter_params.append(
            list_to_filter("projectH2CapacityUOM", project_h2_capacity_uom)
        )
        filter_params.append(
            list_to_filter(
                "h2ProjectOutputCapacityPerYear", h2_project_output_capacity_per_year
            )
        )
        filter_params.append(
            list_to_filter(
                "h2ProjectHydrogenProductionPerYear",
                h2_project_hydrogen_production_per_year,
            )
        )
        filter_params.append(
            list_to_filter(
                "projectElectrolyzerCapacityUOM", project_electrolyzer_capacity_uom
            )
        )
        filter_params.append(
            list_to_filter(
                "h2ProjectElectrolyzerCapacity", h2_project_electrolyzer_capacity
            )
        )
        filter_params.append(list_to_filter("dateAnnounced", date_announced))
        if date_announced_lt is not None:
            filter_params.append(f'dateAnnounced < "{date_announced_lt}"')
        if date_announced_lte is not None:
            filter_params.append(f'dateAnnounced <= "{date_announced_lte}"')
        if date_announced_gt is not None:
            filter_params.append(f'dateAnnounced > "{date_announced_gt}"')
        if date_announced_gte is not None:
            filter_params.append(f'dateAnnounced >= "{date_announced_gte}"')
        filter_params.append(list_to_filter("yearAnnounced", year_announced))
        filter_params.append(
            list_to_filter("datePermittingCompletion", date_permitting_completion)
        )
        if date_permitting_completion_lt is not None:
            filter_params.append(
                f'datePermittingCompletion < "{date_permitting_completion_lt}"'
            )
        if date_permitting_completion_lte is not None:
            filter_params.append(
                f'datePermittingCompletion <= "{date_permitting_completion_lte}"'
            )
        if date_permitting_completion_gt is not None:
            filter_params.append(
                f'datePermittingCompletion > "{date_permitting_completion_gt}"'
            )
        if date_permitting_completion_gte is not None:
            filter_params.append(
                f'datePermittingCompletion >= "{date_permitting_completion_gte}"'
            )
        filter_params.append(list_to_filter("dateFinanced", date_financed))
        if date_financed_lt is not None:
            filter_params.append(f'dateFinanced < "{date_financed_lt}"')
        if date_financed_lte is not None:
            filter_params.append(f'dateFinanced <= "{date_financed_lte}"')
        if date_financed_gt is not None:
            filter_params.append(f'dateFinanced > "{date_financed_gt}"')
        if date_financed_gte is not None:
            filter_params.append(f'dateFinanced >= "{date_financed_gte}"')
        filter_params.append(
            list_to_filter("dateConstructionEstimated", date_construction_estimated)
        )
        if date_construction_estimated_lt is not None:
            filter_params.append(
                f'dateConstructionEstimated < "{date_construction_estimated_lt}"'
            )
        if date_construction_estimated_lte is not None:
            filter_params.append(
                f'dateConstructionEstimated <= "{date_construction_estimated_lte}"'
            )
        if date_construction_estimated_gt is not None:
            filter_params.append(
                f'dateConstructionEstimated > "{date_construction_estimated_gt}"'
            )
        if date_construction_estimated_gte is not None:
            filter_params.append(
                f'dateConstructionEstimated >= "{date_construction_estimated_gte}"'
            )
        filter_params.append(list_to_filter("dateConstruction", date_construction))
        if date_construction_lt is not None:
            filter_params.append(f'dateConstruction < "{date_construction_lt}"')
        if date_construction_lte is not None:
            filter_params.append(f'dateConstruction <= "{date_construction_lte}"')
        if date_construction_gt is not None:
            filter_params.append(f'dateConstruction > "{date_construction_gt}"')
        if date_construction_gte is not None:
            filter_params.append(f'dateConstruction >= "{date_construction_gte}"')
        filter_params.append(list_to_filter("dateCompleted", date_completed))
        if date_completed_lt is not None:
            filter_params.append(f'dateCompleted < "{date_completed_lt}"')
        if date_completed_lte is not None:
            filter_params.append(f'dateCompleted <= "{date_completed_lte}"')
        if date_completed_gt is not None:
            filter_params.append(f'dateCompleted > "{date_completed_gt}"')
        if date_completed_gte is not None:
            filter_params.append(f'dateCompleted >= "{date_completed_gte}"')
        filter_params.append(list_to_filter("dateOnline", date_online))
        if date_online_lt is not None:
            filter_params.append(f'dateOnline < "{date_online_lt}"')
        if date_online_lte is not None:
            filter_params.append(f'dateOnline <= "{date_online_lte}"')
        if date_online_gt is not None:
            filter_params.append(f'dateOnline > "{date_online_gt}"')
        if date_online_gte is not None:
            filter_params.append(f'dateOnline >= "{date_online_gte}"')
        filter_params.append(list_to_filter("yearOnline", year_online))
        filter_params.append(list_to_filter("dateOffline", date_offline))
        if date_offline_lt is not None:
            filter_params.append(f'dateOffline < "{date_offline_lt}"')
        if date_offline_lte is not None:
            filter_params.append(f'dateOffline <= "{date_offline_lte}"')
        if date_offline_gt is not None:
            filter_params.append(f'dateOffline > "{date_offline_gt}"')
        if date_offline_gte is not None:
            filter_params.append(f'dateOffline >= "{date_offline_gte}"')
        filter_params.append(list_to_filter("yearOffline", year_offline))
        filter_params.append(
            list_to_filter(
                "h2ProjectHydrogenTechnology", h2_project_hydrogen_technology
            )
        )
        filter_params.append(list_to_filter("hydrogenTechnology", hydrogen_technology))
        filter_params.append(
            list_to_filter(
                "h2ProjectFeedstockEnergyValue", h2_project_feedstock_energy_value
            )
        )
        filter_params.append(
            list_to_filter("h2ProjectWindOnCapacityMW", h2_project_wind_on_capacity_mw)
        )
        filter_params.append(
            list_to_filter("h2ProjectWindOfCapacityMW", h2_project_wind_of_capacity_mw)
        )
        filter_params.append(
            list_to_filter("h2ProjectPVCapacityMW", h2_project_pv_capacity_mw)
        )
        filter_params.append(
            list_to_filter("h2ProjectHydroCapacityMW", h2_project_hydro_capacity_mw)
        )
        filter_params.append(
            list_to_filter("h2ProjectNuclearCapacityMW", h2_project_nuclear_capacity_mw)
        )
        filter_params.append(
            list_to_filter(
                "h2ProjectOtherRenewablesCapacityMW",
                h2_project_other_renewables_capacity_mw,
            )
        )
        filter_params.append(
            list_to_filter(
                "h2ProjectTotalRenewableCapacityMW",
                h2_project_total_renewable_capacity_mw,
            )
        )
        filter_params.append(
            list_to_filter(
                "h2ProjectAmmoniaCapacityTPY", h2_project_ammonia_capacity_tpy
            )
        )
        filter_params.append(
            list_to_filter(
                "h2ProjectAmmoniaProductionTPY", h2_project_ammonia_production_tpy
            )
        )
        filter_params.append(
            list_to_filter(
                "h2ProjectMethanolCapacityTPY", h2_project_methanol_capacity_tpy
            )
        )
        filter_params.append(
            list_to_filter(
                "h2ProjectMethanolProductionTPY", h2_project_methanol_production_tpy
            )
        )
        filter_params.append(list_to_filter("h2OutputProduct", h2_output_product))
        filter_params.append(
            list_to_filter("h2OutputProductDetail", h2_output_product_detail)
        )
        filter_params.append(
            list_to_filter("h2PrimaryEndUseSector", h2_primary_end_use_sector)
        )
        filter_params.append(
            list_to_filter(
                "h2PrimaryEndUseSectorDetail", h2_primary_end_use_sector_detail
            )
        )
        filter_params.append(
            list_to_filter("h2SecondaryEndUseSector", h2_secondary_end_use_sector)
        )
        filter_params.append(
            list_to_filter(
                "h2SecondaryEndUseSectorDetail", h2_secondary_end_use_sector_detail
            )
        )
        filter_params.append(
            list_to_filter("h2ProjectWillExport", h2_project_will_export)
        )
        filter_params.append(
            list_to_filter("h2ProjectExportProduct", h2_project_export_product)
        )
        filter_params.append(
            list_to_filter("h2ProjectExportCapacityTPY", h2_project_export_capacity_tpy)
        )
        filter_params.append(
            list_to_filter(
                "h2ProjectDerivativeExportCapacityTPY",
                h2_project_derivative_export_capacity_tpy,
            )
        )
        filter_params.append(
            list_to_filter(
                "h2ExportDestinationGeography", h2_export_destination_geography
            )
        )
        filter_params.append(
            list_to_filter(
                "h2ProjectLiquifierCapacityTPY", h2_project_liquifier_capacity_tpy
            )
        )
        filter_params.append(
            list_to_filter("h2ProjectCO2CaptureTPY", h2_project_co2_capture_tpy)
        )
        filter_params.append(list_to_filter("investmentCurrency", investment_currency))
        filter_params.append(
            list_to_filter(
                "investmentValueLocalReported", investment_value_local_reported
            )
        )
        filter_params.append(list_to_filter("investmentValue", investment_value))
        filter_params.append(list_to_filter("investmentUSDValue", investment_usd_value))
        filter_params.append(
            list_to_filter("capexSupportSchemeName", capex_support_scheme_name)
        )
        filter_params.append(list_to_filter("hasCapexSupport", has_capex_support))
        filter_params.append(list_to_filter("financingCurrency", financing_currency))
        filter_params.append(list_to_filter("financingValue", financing_value))
        filter_params.append(list_to_filter("financingUSDValue", financing_usd_value))
        filter_params.append(list_to_filter("financingProvider", financing_provider))
        filter_params.append(list_to_filter("fundingCurrency", funding_currency))
        filter_params.append(list_to_filter("fundingValue", funding_value))
        filter_params.append(list_to_filter("fundingUSDValue", funding_usd_value))
        filter_params.append(list_to_filter("fundingProvider", funding_provider))
        filter_params.append(
            list_to_filter("fundingSchemeDetail", funding_scheme_detail)
        )
        filter_params.append(
            list_to_filter("projectSPVCompanyName", project_spv_company_name)
        )
        filter_params.append(list_to_filter("developer", developer))
        filter_params.append(list_to_filter("operator", operator))
        filter_params.append(list_to_filter("epcContractorH2", epc_contractor_h2))
        filter_params.append(list_to_filter("feedContractor", feed_contractor))
        filter_params.append(
            list_to_filter("electrolyzerSupplyFactory", electrolyzer_supply_factory)
        )
        filter_params.append(
            list_to_filter(
                "electrolyzerSupplyFactoryGeography",
                electrolyzer_supply_factory_geography,
            )
        )
        filter_params.append(
            list_to_filter(
                "electrolyzerTechnologyGeography", electrolyzer_technology_geography
            )
        )
        filter_params.append(
            list_to_filter(
                "h2ProjectElectrolyzerSupplier", h2_project_electrolyzer_supplier
            )
        )
        filter_params.append(
            list_to_filter(
                "h2ProjectPowerInfratructureSupplier",
                h2_project_power_infratructure_supplier,
            )
        )
        filter_params.append(list_to_filter("oandMContractor", oand_m_contractor))
        filter_params.append(
            list_to_filter("oandMContractStartDate", oand_m_contract_start_date)
        )
        if oand_m_contract_start_date_lt is not None:
            filter_params.append(
                f'oandMContractStartDate < "{oand_m_contract_start_date_lt}"'
            )
        if oand_m_contract_start_date_lte is not None:
            filter_params.append(
                f'oandMContractStartDate <= "{oand_m_contract_start_date_lte}"'
            )
        if oand_m_contract_start_date_gt is not None:
            filter_params.append(
                f'oandMContractStartDate > "{oand_m_contract_start_date_gt}"'
            )
        if oand_m_contract_start_date_gte is not None:
            filter_params.append(
                f'oandMContractStartDate >= "{oand_m_contract_start_date_gte}"'
            )
        filter_params.append(list_to_filter("oandMDurationYear", oand_m_duration_year))
        filter_params.append(
            list_to_filter("oandMContractEndDate", oand_m_contract_end_date)
        )
        if oand_m_contract_end_date_lt is not None:
            filter_params.append(
                f'oandMContractEndDate < "{oand_m_contract_end_date_lt}"'
            )
        if oand_m_contract_end_date_lte is not None:
            filter_params.append(
                f'oandMContractEndDate <= "{oand_m_contract_end_date_lte}"'
            )
        if oand_m_contract_end_date_gt is not None:
            filter_params.append(
                f'oandMContractEndDate > "{oand_m_contract_end_date_gt}"'
            )
        if oand_m_contract_end_date_gte is not None:
            filter_params.append(
                f'oandMContractEndDate >= "{oand_m_contract_end_date_gte}"'
            )
        filter_params.append(list_to_filter("primaryOwner", primary_owner))
        filter_params.append(list_to_filter("primaryOwnerShare", primary_owner_share))
        filter_params.append(list_to_filter("otherOwner", other_owner))
        filter_params.append(list_to_filter("legacyOwner", legacy_owner))
        filter_params.append(list_to_filter("offtakeName", offtake_name))
        filter_params.append(list_to_filter("offtaker", offtaker))
        filter_params.append(
            list_to_filter("epcContractorAmmonia", epc_contractor_ammonia)
        )
        filter_params.append(list_to_filter("cO2EndUseDetail", c_o2_end_use_detail))
        filter_params.append(
            list_to_filter(
                "h2ProjectCarbonIntensityKgCO2perKgH2",
                h2_project_carbon_intensity_kg_co2per_kg_h2,
            )
        )
        filter_params.append(
            list_to_filter("h2ProjectIsGridConnected", h2_project_is_grid_connected)
        )
        filter_params.append(
            list_to_filter(
                "h2ProjectOnsiteStorageCapacityTon",
                h2_project_onsite_storage_capacity_ton,
            )
        )
        filter_params.append(
            list_to_filter(
                "h2ProjectAmmoniaStorageCapacityTon",
                h2_project_ammonia_storage_capacity_ton,
            )
        )
        filter_params.append(
            list_to_filter(
                "h2ProjectBatteryStorageCapacityMWh",
                h2_project_battery_storage_capacity_m_wh,
            )
        )
        filter_params.append(
            list_to_filter(
                "h2ProjectWasteToHydrogenFeedstockDetail",
                h2_project_waste_to_hydrogen_feedstock_detail,
            )
        )
        filter_params.append(
            list_to_filter("h2ProjectWaterSourceDetail", h2_project_water_source_detail)
        )
        filter_params.append(
            list_to_filter("h2ProjectHeatSourceDetail", h2_project_heat_source_detail)
        )
        filter_params.append(
            list_to_filter("h2ProjectGasConsumptionTPY", h2_project_gas_consumption_tpy)
        )
        filter_params.append(
            list_to_filter(
                "h2ProjectProductionSupportProviderDetail",
                h2_project_production_support_provider_detail,
            )
        )
        filter_params.append(
            list_to_filter(
                "h2ProjectProductionSupportSchemeDetail",
                h2_project_production_support_scheme_detail,
            )
        )
        filter_params.append(
            list_to_filter(
                "h2ProjectProductionSupportValueLocalPerKgH2",
                h2_project_production_support_value_local_per_kg_h2,
            )
        )
        filter_params.append(
            list_to_filter("productionSupportCurrency", production_support_currency)
        )
        filter_params.append(
            list_to_filter(
                "productionSupportValueLocalperKg", production_support_value_localper_kg
            )
        )
        filter_params.append(
            list_to_filter("ammoniaEndUseDetail", ammonia_end_use_detail)
        )
        filter_params.append(
            list_to_filter(
                "ammoniaPlantEquipmentSupplier", ammonia_plant_equipment_supplier
            )
        )
        filter_params.append(list_to_filter("ammoniaOperator", ammonia_operator))
        filter_params.append(
            list_to_filter("ammoniaPrimaryOwner", ammonia_primary_owner)
        )
        filter_params.append(list_to_filter("ammoniaOtherOwner", ammonia_other_owner))
        filter_params.append(list_to_filter("ammoniaLegacyOwner", ammonia_legacy_owner))
        filter_params.append(list_to_filter("createdTime", created_time))
        if created_time_lt is not None:
            filter_params.append(f'createdTime < "{created_time_lt}"')
        if created_time_lte is not None:
            filter_params.append(f'createdTime <= "{created_time_lte}"')
        if created_time_gt is not None:
            filter_params.append(f'createdTime > "{created_time_gt}"')
        if created_time_gte is not None:
            filter_params.append(f'createdTime >= "{created_time_gte}"')
        filter_params.append(list_to_filter("modifiedTime", modified_time))
        if modified_time_lt is not None:
            filter_params.append(f'modifiedTime < "{modified_time_lt}"')
        if modified_time_lte is not None:
            filter_params.append(f'modifiedTime <= "{modified_time_lte}"')
        if modified_time_gt is not None:
            filter_params.append(f'modifiedTime > "{modified_time_gt}"')
        if modified_time_gte is not None:
            filter_params.append(f'modifiedTime >= "{modified_time_gte}"')
        filter_params = [fp for fp in filter_params if fp != ""]
        if filter_exp is None:
            filter_exp = " AND ".join(filter_params)
        elif filter_params:
            filter_exp = " AND ".join(filter_params) + " AND (" + filter_exp + ")"
        params = {"page": page, "pageSize": page_size, "filter": filter_exp}
        return get_data(
            path="analytics/cet/projects/v1/hydrogen",
            params=params,
            df_fn=self._convert_to_df,
            raw=raw,
            paginate=paginate,
        )

    def get_bioenergy(
        self,
        *,
        project_name: Optional[Union[list[str], Series[str], str]] = None,
        project_name_native: Optional[Union[list[str], Series[str], str]] = None,
        project_phase: Optional[Union[list[str], Series[str], str]] = None,
        project_name_full: Optional[Union[list[str], Series[str], str]] = None,
        bioenergy_project_cluster_numberof_plants: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        record_id: Optional[Union[list[str], Series[str], str]] = None,
        technology: Optional[Union[list[str], Series[str], str]] = None,
        technology_major: Optional[Union[list[str], Series[str], str]] = None,
        bioenergy_project_output_product: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        technologies_present: Optional[Union[list[str], Series[str], str]] = None,
        is_hybrid_project: Optional[Union[list[str], Series[str], str]] = None,
        tender_name: Optional[Union[list[str], Series[str], str]] = None,
        is_tendered_project: Optional[Union[list[str], Series[str], str]] = None,
        geography: Optional[Union[list[str], Series[str], str]] = None,
        iso_rto_region: Optional[Union[list[str], Series[str], str]] = None,
        region_minor: Optional[Union[list[str], Series[str], str]] = None,
        region_major: Optional[Union[list[str], Series[str], str]] = None,
        state_province: Optional[Union[list[str], Series[str], str]] = None,
        city_county: Optional[Union[list[str], Series[str], str]] = None,
        latitude: Optional[Union[list[str], Series[str], str]] = None,
        longitude: Optional[Union[list[str], Series[str], str]] = None,
        project_status: Optional[Union[list[str], Series[str], str]] = None,
        project_status_major: Optional[Union[list[str], Series[str], str]] = None,
        project_capacity_uom: Optional[Union[list[str], Series[str], str]] = None,
        project_production_capacity: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        biomethane_project_upgrading_technology: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        biomethane_project_feedstock: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        biomethane_project_certificates: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        biomethane_project_grid_connection: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        date_announced: Optional[date] = None,
        date_announced_lt: Optional[date] = None,
        date_announced_lte: Optional[date] = None,
        date_announced_gt: Optional[date] = None,
        date_announced_gte: Optional[date] = None,
        year_announced: Optional[Union[list[str], Series[str], str]] = None,
        date_permitting_completion: Optional[date] = None,
        date_permitting_completion_lt: Optional[date] = None,
        date_permitting_completion_lte: Optional[date] = None,
        date_permitting_completion_gt: Optional[date] = None,
        date_permitting_completion_gte: Optional[date] = None,
        date_financed: Optional[date] = None,
        date_financed_lt: Optional[date] = None,
        date_financed_lte: Optional[date] = None,
        date_financed_gt: Optional[date] = None,
        date_financed_gte: Optional[date] = None,
        date_construction: Optional[date] = None,
        date_construction_lt: Optional[date] = None,
        date_construction_lte: Optional[date] = None,
        date_construction_gt: Optional[date] = None,
        date_construction_gte: Optional[date] = None,
        date_completed: Optional[date] = None,
        date_completed_lt: Optional[date] = None,
        date_completed_lte: Optional[date] = None,
        date_completed_gt: Optional[date] = None,
        date_completed_gte: Optional[date] = None,
        date_online: Optional[date] = None,
        date_online_lt: Optional[date] = None,
        date_online_lte: Optional[date] = None,
        date_online_gt: Optional[date] = None,
        date_online_gte: Optional[date] = None,
        year_online: Optional[Union[list[str], Series[str], str]] = None,
        date_offline: Optional[date] = None,
        date_offline_lt: Optional[date] = None,
        date_offline_lte: Optional[date] = None,
        date_offline_gt: Optional[date] = None,
        date_offline_gte: Optional[date] = None,
        year_offline: Optional[Union[list[str], Series[str], str]] = None,
        investment_currency: Optional[Union[list[str], Series[str], str]] = None,
        investment_value: Optional[Union[list[str], Series[str], str]] = None,
        investment_usd_value: Optional[Union[list[str], Series[str], str]] = None,
        financing_currency: Optional[Union[list[str], Series[str], str]] = None,
        financing_value: Optional[Union[list[str], Series[str], str]] = None,
        financing_usd_value: Optional[Union[list[str], Series[str], str]] = None,
        financing_provider: Optional[Union[list[str], Series[str], str]] = None,
        funding_currency: Optional[Union[list[str], Series[str], str]] = None,
        funding_value: Optional[Union[list[str], Series[str], str]] = None,
        funding_usd_value: Optional[Union[list[str], Series[str], str]] = None,
        funding_provider: Optional[Union[list[str], Series[str], str]] = None,
        project_spv_company_name: Optional[Union[list[str], Series[str], str]] = None,
        developer: Optional[Union[list[str], Series[str], str]] = None,
        operator: Optional[Union[list[str], Series[str], str]] = None,
        epc_contractor: Optional[Union[list[str], Series[str], str]] = None,
        feed_contractor: Optional[Union[list[str], Series[str], str]] = None,
        oand_m_contractor: Optional[Union[list[str], Series[str], str]] = None,
        oand_m_contract_start_date: Optional[date] = None,
        oand_m_contract_start_date_lt: Optional[date] = None,
        oand_m_contract_start_date_lte: Optional[date] = None,
        oand_m_contract_start_date_gt: Optional[date] = None,
        oand_m_contract_start_date_gte: Optional[date] = None,
        oand_m_duration_year: Optional[Union[list[str], Series[str], str]] = None,
        oand_m_contract_end_date: Optional[date] = None,
        oand_m_contract_end_date_lt: Optional[date] = None,
        oand_m_contract_end_date_lte: Optional[date] = None,
        oand_m_contract_end_date_gt: Optional[date] = None,
        oand_m_contract_end_date_gte: Optional[date] = None,
        primary_owner: Optional[Union[list[str], Series[str], str]] = None,
        primary_owner_share: Optional[Union[list[str], Series[str], str]] = None,
        other_owner: Optional[Union[list[str], Series[str], str]] = None,
        legacy_owner: Optional[Union[list[str], Series[str], str]] = None,
        created_time: Optional[date] = None,
        created_time_lt: Optional[date] = None,
        created_time_lte: Optional[date] = None,
        created_time_gt: Optional[date] = None,
        created_time_gte: Optional[date] = None,
        modified_time: Optional[date] = None,
        modified_time_lt: Optional[date] = None,
        modified_time_lte: Optional[date] = None,
        modified_time_gt: Optional[date] = None,
        modified_time_gte: Optional[date] = None,
        filter_exp: Optional[str] = None,
        page: int = 1,
        page_size: int = 5000,
        raw: bool = False,
        paginate: bool = False,
    ) -> Union[DataFrame, Response]:
        """Get data from the bioenergy dataset (Bioenergy Projects).

        Table of key data points relating to bioenergy production plants, including information on location, capacity, stakeholders, technology, status and more.

        Parameters
        ----------
        project_name: Optional[Union[list[str], Series[str], str]]
            Official or publicly known name of the project. Used for project-level tracking and correlation with asset databases.
        project_name_native: Optional[Union[list[str], Series[str], str]]
            Native or local-language version of the project name, if applicable. Supports regional context and enhances recognition in non-English-speaking markets.
        project_phase: Optional[Union[list[str], Series[str], str]]
            Indicates the specific stage or phase of the project’s development, such as Phase 1, Phase 2, Pilot, or Expansion. For instance it helps differentiate between multiple phases within a single wind farm or cluster.
        project_name_full: Optional[Union[list[str], Series[str], str]]
            Extended full name of the project created by amalgamating the project name with the project phase.
        bioenergy_project_cluster_numberof_plants: Optional[Union[list[str], Series[str], str]]
            The total number of individual plants that constitute the cluster.
        record_id: Optional[Union[list[str], Series[str], str]]
            A unique alphanumeric identifier assigned to each record using internal naming conventions. The format ensures consistency, deduplication, and cross-system integration. Each ID includes a team/source prefix (e.g., CET), a technology tag (e.g., ESS, WIND, PV), a concept label indicating asset type (e.g., PROJ for project, FAC for factory), and a sequential numeric code (e.g., CETPROJSMR8, CETESSFAC1194)
        technology: Optional[Union[list[str], Series[str], str]]
            The primary energy generation, storage, transmission, or conversion technology associated with the asset or facility.
        technology_major: Optional[Union[list[str], Series[str], str]]
            The top-level category representing the hierarchical parent of the specific technology. It provides a generalized classification of the asset's function within the energy system (e.g., power generation, energy storage, hydrogen production)
        bioenergy_project_output_product: Optional[Union[list[str], Series[str], str]]
            This term encompasses the various output products generated by a biodigestion facility utilizing anaerobic digestion processes. These products include biomethane, Biogenic CO2 and Bio-LNG (Liquefied biomethane)
        technologies_present: Optional[Union[list[str], Series[str], str]]
            Field listing all technologies deployed within the hybrid project (e.g., Wind, Solar, Energy Storage, Hydrogen). Enables multi-technology tracking and categorization.
        is_hybrid_project: Optional[Union[list[str], Series[str], str]]
            Binary flag (Yes/No) indicating whether the project integrates multiple technologies (e.g., wind-solar hybrid, wind-storage hybrid). Used to identify hybridization in project architecture.
        tender_name: Optional[Union[list[str], Series[str], str]]
            Name of the tender associated with the project.
        is_tendered_project: Optional[Union[list[str], Series[str], str]]
            Indicator of whether the project has gone through a formal tendering process.
        geography: Optional[Union[list[str], Series[str], str]]
            Official S&P Global Ontology classification for geography and regions
        iso_rto_region: Optional[Union[list[str], Series[str], str]]
            Indicates the Independent System Operator (ISO) or Regional Transmission Organization (RTO) jurisdiction the project falls under. Primarily used for U.S.-based projects to classify grid connectivity zones such as PJM, ERCOT, MISO, CAISO, etc. Enables transmission-level segmentation and regulatory analysis.
        region_minor: Optional[Union[list[str], Series[str], str]]
            Subregional grouping derived from Geography to enable structured aggregation and analysis. Examples: Southeast Asia, Central Europe, East Africa.
        region_major: Optional[Union[list[str], Series[str], str]]
            High-level macro-region associated with the Geography, used for global rollups and strategic segmentation. Examples: Asia Pacific, Europe, Middle East & Africa, Americas.
        state_province: Optional[Union[list[str], Series[str], str]]
            Name of the state, province, or equivalent first-level administrative division associated with the geography.
        city_county: Optional[Union[list[str], Series[str], str]]
            Name of the city, municipality, or county where the entity (e.g., factory, plant, project site) is located.
        latitude: Optional[Union[list[str], Series[str], str]]
            Latitude coordinate of the asset location, stored in decimal format.
        longitude: Optional[Union[list[str], Series[str], str]]
            Longitude coordinate of the factory location, stored in decimal format.
        project_status: Optional[Union[list[str], Series[str], str]]
            Granular lifecycle status of the project based on public disclosures or internal tracking. Values reflect specific development stages such as “Announced,” “Permitted,” “Under Construction,” “Operational,” or “Decommissioned.” Serves as the base for categorization into broader lifecycle groups.
        project_status_major: Optional[Union[list[str], Series[str], str]]
            Standardized parent category that groups granular project statuses into broader lifecycle stages such as “Planned,” “Construction,” “Operating,” or “Retired.” Used for simplified filtering and high-level comparison across technologies and geographies.
        project_capacity_uom: Optional[Union[list[str], Series[str], str]]
            Reference to the official S&P Global Ontology unit of measure (e.g., megawatts, metric tons).
        project_production_capacity: Optional[Union[list[str], Series[str], str]]
            Production capacity refers to the nominal output capability of the equipment. In the context of biomethane, this value indicates the maximum amount of biomethane that can be produced by the biogas purification unit over the course of a year. For biogenic CO2, it represents the maximum recovery of CO2 permitted within the biogas purification unit. Regarding bio-LNG, it refers to the maximum capacity for biomethane liquefaction within the liquefaction system.
        biomethane_project_upgrading_technology: Optional[Union[list[str], Series[str], str]]
            Upgrading technology refers to the method employed to enhance the quality of biogas, facilitating the production of biomethane. These technologies include membrane separation, pressure swing adsorption (PSA), water scrubbing, chemical scrubbing and cryogenic separation.
        biomethane_project_feedstock: Optional[Union[list[str], Series[str], str]]
            Biomethane feedstock refers to the organic materials utilized as inputs in a biodigester for the production of biogas and biomethane. This feedstock can include a variety of sources such as agricultural residues, municipal solid waste (MSW), materials from wastewater treatment plants (WWTP), landfill gas, and industrial organic waste
        biomethane_project_certificates: Optional[Union[list[str], Series[str], str]]
            Refers to the sustainability certification that is granted to a biomethane plant, signifying its adherence to environmental, social, and economic standards in the production of biomethane.
        biomethane_project_grid_connection: Optional[Union[list[str], Series[str], str]]
            Assess whether the biomethane is connected to the gas grid, detailing the nature of this connection.
        date_announced: Optional[date]
            Full date when the entity (e.g., factory, asset, equipment supply contract, or project) was publicly announced or disclosed by a stakeholder. (DD/MM/YYYY)
        date_announced_lt: Optional[date]
            Filter records where date announced is less than the supplied date.
        date_announced_lte: Optional[date]
            Filter records where date announced is less than or equal to the supplied date.
        date_announced_gt: Optional[date]
            Filter records where date announced is greater than the supplied date.
        date_announced_gte: Optional[date]
            Filter records where date announced is greater than or equal to the supplied date.
        year_announced: Optional[Union[list[str], Series[str], str]]
            Calendar year in which the entity (e.g., factory, asset, equipment supply contract, or project) was publicly announced. (YYYY)
        date_permitting_completion: Optional[date]
            Full date when the project completed all required permitting or regulatory approvals. Indicates regulatory readiness to proceed to financing or construction. (MM/DD/YYYY)
        date_permitting_completion_lt: Optional[date]
            Filter records where date permitting completion is less than the supplied date.
        date_permitting_completion_lte: Optional[date]
            Filter records where date permitting completion is less than or equal to the supplied date.
        date_permitting_completion_gt: Optional[date]
            Filter records where date permitting completion is greater than the supplied date.
        date_permitting_completion_gte: Optional[date]
            Filter records where date permitting completion is greater than or equal to the supplied date.
        date_financed: Optional[date]
            Full date when the project achieved financial close or secured binding financing commitments. Used to mark the start of execution phase. (MM/DD/YYYY)
        date_financed_lt: Optional[date]
            Filter records where date financed is less than the supplied date.
        date_financed_lte: Optional[date]
            Filter records where date financed is less than or equal to the supplied date.
        date_financed_gt: Optional[date]
            Filter records where date financed is greater than the supplied date.
        date_financed_gte: Optional[date]
            Filter records where date financed is greater than or equal to the supplied date.
        date_construction: Optional[date]
            Full date when construction or physical build-out of the entity (e.g., factory, asset, project) commenced. Typically marks the start of civil works or infrastructure installation. (DD/MM/YYYY)
        date_construction_lt: Optional[date]
            Filter records where date construction is less than the supplied date.
        date_construction_lte: Optional[date]
            Filter records where date construction is less than or equal to the supplied date.
        date_construction_gt: Optional[date]
            Filter records where date construction is greater than the supplied date.
        date_construction_gte: Optional[date]
            Filter records where date construction is greater than or equal to the supplied date.
        date_completed: Optional[date]
            Full date when major construction activities for the project were completed. May precede grid interconnection or commissioning. (MM/DD/YYYY)
        date_completed_lt: Optional[date]
            Filter records where date completed is less than the supplied date.
        date_completed_lte: Optional[date]
            Filter records where date completed is less than or equal to the supplied date.
        date_completed_gt: Optional[date]
            Filter records where date completed is greater than the supplied date.
        date_completed_gte: Optional[date]
            Filter records where date completed is greater than or equal to the supplied date.
        date_online: Optional[date]
            Full date when the project was commissioned and began generating power or delivering product or equipment. Used to confirm the start date for commercial operations.
        date_online_lt: Optional[date]
            Filter records where date online is less than the supplied date.
        date_online_lte: Optional[date]
            Filter records where date online is less than or equal to the supplied date.
        date_online_gt: Optional[date]
            Filter records where date online is greater than the supplied date.
        date_online_gte: Optional[date]
            Filter records where date online is greater than or equal to the supplied date.
        year_online: Optional[Union[list[str], Series[str], str]]
            Calendar year in which the entity (e.g., factory, asset, project) became operational or entered into service. (YYYY)
        date_offline: Optional[date]
            Full date when the entity (e.g., factory, asset, project) ceased operations, was decommissioned, or formally retired. (DD/MM/YYYY)
        date_offline_lt: Optional[date]
            Filter records where date offline is less than the supplied date.
        date_offline_lte: Optional[date]
            Filter records where date offline is less than or equal to the supplied date.
        date_offline_gt: Optional[date]
            Filter records where date offline is greater than the supplied date.
        date_offline_gte: Optional[date]
            Filter records where date offline is greater than or equal to the supplied date.
        year_offline: Optional[Union[list[str], Series[str], str]]
            Calendar year in which the entity (e.g., factory, asset, project) ceased operations, was decommissioned, or formally retired. (YYYY)
        investment_currency: Optional[Union[list[str], Series[str], str]]
            Reference to the official currency associated with the total investment value.
        investment_value: Optional[Union[list[str], Series[str], str]]
            Total investment value associated with the entity, expressed in the designated investment currency. Represents capital expenditure for establishment, procurement, or expansion activities.
        investment_usd_value: Optional[Union[list[str], Series[str], str]]
            Total investment value associated with the entity, expressed in the designated investment currency. Represents capital expenditure for establishment, procurement, or expansion activities.
        financing_currency: Optional[Union[list[str], Series[str], str]]
            Reference to the official currency associated with the total investment value.
        financing_value: Optional[Union[list[str], Series[str], str]]
            Total financing value associated with the entity, expressed in the designated financing currency. Represents debt-based or repayable capital secured for construction, development, or procurement activities.
        financing_usd_value: Optional[Union[list[str], Series[str], str]]
            Total financing value associated with the entity, expressed in the designated financing currency. Represents debt-based or repayable capital secured for construction, development, or procurement activities.
        financing_provider: Optional[Union[list[str], Series[str], str]]
            Name of the company or financial institution providing financing for the entity (e.g., factory, port, or project). Represents a source of repayable capital such as loans, credit facilities, or structured finance instruments.
        funding_currency: Optional[Union[list[str], Series[str], str]]
            Reference to the official currency associated with the total funding value.
        funding_value: Optional[Union[list[str], Series[str], str]]
            Total funding value associated with the entity, expressed in the designated funding currency. Represents non-repayable capital received through grants, subsidies, or public programs that do not require financial return.
        funding_usd_value: Optional[Union[list[str], Series[str], str]]
            Total funding value associated with the entity, expressed in the designated funding currency. Represents non-repayable capital received through grants, subsidies, or public programs that do not require financial return.
        funding_provider: Optional[Union[list[str], Series[str], str]]
            Name of the organization or agency providing funding for the entity (e.g., factory, port, or project). Represents a source of non-repayable capital such as grants, subsidies, or public incentive programs.
        project_spv_company_name: Optional[Union[list[str], Series[str], str]]
            Name of the Special Purpose Vehicle (SPV) company established specifically for the development, ownership, or operation of the project. SPVs are commonly used for isolating project risks and facilitating financing structures.
        developer: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies responsible for developing the entity (e.g., project, factory, or asset). This field captures the entity that led or coordinated the development process.
        operator: Optional[Union[list[str], Series[str], str]]
            Name of the company responsible for operating the entity (e.g., factory, project, port). This entity oversees day-to-day management, execution, and operational activities.
        epc_contractor: Optional[Union[list[str], Series[str], str]]
            Name of the Engineering, Procurement, and Construction (EPC) contractor responsible for executing the project. This entity oversees turnkey delivery of the infrastructure.
        feed_contractor: Optional[Union[list[str], Series[str], str]]
            Name of the company or financial institution conducting the front-end engineering and design for the entity (e.g., factory, port, or project).
        oand_m_contractor: Optional[Union[list[str], Series[str], str]]
            Name of the company responsible for operations and maintenance (O&M) of the project. This entity manages day-to-day functioning, repairs, and ongoing performance.
        oand_m_contract_start_date: Optional[date]
            Full date when the operations and maintenance contract is scheduled to begin or was initiated. Used to establish the operational responsibility timeline. (MM/DD/YYYY)
        oand_m_contract_start_date_lt: Optional[date]
            Filter records where oand m contract start date is less than the supplied date.
        oand_m_contract_start_date_lte: Optional[date]
            Filter records where oand m contract start date is less than or equal to the supplied date.
        oand_m_contract_start_date_gt: Optional[date]
            Filter records where oand m contract start date is greater than the supplied date.
        oand_m_contract_start_date_gte: Optional[date]
            Filter records where oand m contract start date is greater than or equal to the supplied date.
        oand_m_duration_year: Optional[Union[list[str], Series[str], str]]
            Duration (in years) of the operations and maintenance (O&M) contract.
        oand_m_contract_end_date: Optional[date]
            Full date when the operations and maintenance (O&M) contract is scheduled to end. Calculated by adding the duration in years to the contract start date. (MM/DD/YYYY)
        oand_m_contract_end_date_lt: Optional[date]
            Filter records where oand m contract end date is less than the supplied date.
        oand_m_contract_end_date_lte: Optional[date]
            Filter records where oand m contract end date is less than or equal to the supplied date.
        oand_m_contract_end_date_gt: Optional[date]
            Filter records where oand m contract end date is greater than the supplied date.
        oand_m_contract_end_date_gte: Optional[date]
            Filter records where oand m contract end date is greater than or equal to the supplied date.
        primary_owner: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies designated as the primary owner of the entity (e.g., factory, port, or project). This entity is allocated a share of the associated capacity and typically plays a lead role in development, operation, or strategic control.
        primary_owner_share: Optional[Union[list[str], Series[str], str]]
            Comma-separated numeric values indicating the ownership share (%) allocated to each primary owner of the entity (e.g., factory, port, or project). The order of values must match the order of primary owners listed. Field may be left blank if ownership is equally distributed or unknown.
        other_owner: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies identified as secondary owners or stakeholders in the entity (e.g., factory, port, or project). These entities do not receive any allocation of the associated capacity but may participate in development, financing, or shared control.
        legacy_owner: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies previously designated as owner(s) of the entity (e.g., factory, port, or project). Used to capture historical ownership information no longer active in the current period.
        created_time: Optional[date]
            Timestamp indicating when the factory record was first created in the system. Important for version tracking, internal audits, and source accountability.
        created_time_lt: Optional[date]
            Filter records where created time is less than the supplied date.
        created_time_lte: Optional[date]
            Filter records where created time is less than or equal to the supplied date.
        created_time_gt: Optional[date]
            Filter records where created time is greater than the supplied date.
        created_time_gte: Optional[date]
            Filter records where created time is greater than or equal to the supplied date.
        modified_time: Optional[date]
            Timestamp of the most recent update made to the factory record. Ensures traceability of changes.
        modified_time_lt: Optional[date]
            Filter records where modified time is less than the supplied date.
        modified_time_lte: Optional[date]
            Filter records where modified time is less than or equal to the supplied date.
        modified_time_gt: Optional[date]
            Filter records where modified time is greater than the supplied date.
        modified_time_gte: Optional[date]
            Filter records where modified time is greater than or equal to the supplied date.
        filter_exp: Optional[str]
            Optional filter expression appended to filters generated from the other arguments.
        page: int
            Page number to retrieve.
        page_size: int
            Maximum number of records to retrieve per page.
        raw: bool
            When True, return the raw requests Response instead of a DataFrame.
        paginate: bool
            When True, retrieve all available pages.

        Returns
        -------
        DataFrame or Response
            A normalized pandas DataFrame, or the raw response when ``raw=True``."""
        filter_params: list[str] = []
        filter_params.append(list_to_filter("projectName", project_name))
        filter_params.append(list_to_filter("projectNameNative", project_name_native))
        filter_params.append(list_to_filter("projectPhase", project_phase))
        filter_params.append(list_to_filter("projectNameFull", project_name_full))
        filter_params.append(
            list_to_filter(
                "bioenergyProjectClusterNumberofPlants",
                bioenergy_project_cluster_numberof_plants,
            )
        )
        filter_params.append(list_to_filter("recordID", record_id))
        filter_params.append(list_to_filter("technology", technology))
        filter_params.append(list_to_filter("technologyMajor", technology_major))
        filter_params.append(
            list_to_filter(
                "bioenergyProjectOutputProduct", bioenergy_project_output_product
            )
        )
        filter_params.append(
            list_to_filter("technologiesPresent", technologies_present)
        )
        filter_params.append(list_to_filter("isHybridProject", is_hybrid_project))
        filter_params.append(list_to_filter("tenderName", tender_name))
        filter_params.append(list_to_filter("isTenderedProject", is_tendered_project))
        filter_params.append(list_to_filter("geography", geography))
        filter_params.append(list_to_filter("isoRtoRegion", iso_rto_region))
        filter_params.append(list_to_filter("regionMinor", region_minor))
        filter_params.append(list_to_filter("regionMajor", region_major))
        filter_params.append(list_to_filter("stateProvince", state_province))
        filter_params.append(list_to_filter("cityCounty", city_county))
        filter_params.append(list_to_filter("latitude", latitude))
        filter_params.append(list_to_filter("longitude", longitude))
        filter_params.append(list_to_filter("projectStatus", project_status))
        filter_params.append(list_to_filter("projectStatusMajor", project_status_major))
        filter_params.append(list_to_filter("projectCapacityUOM", project_capacity_uom))
        filter_params.append(
            list_to_filter("projectProductionCapacity", project_production_capacity)
        )
        filter_params.append(
            list_to_filter(
                "biomethaneProjectUpgradingTechnology",
                biomethane_project_upgrading_technology,
            )
        )
        filter_params.append(
            list_to_filter("biomethaneProjectFeedstock", biomethane_project_feedstock)
        )
        filter_params.append(
            list_to_filter(
                "biomethaneProjectCertificates", biomethane_project_certificates
            )
        )
        filter_params.append(
            list_to_filter(
                "biomethaneProjectGridConnection", biomethane_project_grid_connection
            )
        )
        filter_params.append(list_to_filter("dateAnnounced", date_announced))
        if date_announced_lt is not None:
            filter_params.append(f'dateAnnounced < "{date_announced_lt}"')
        if date_announced_lte is not None:
            filter_params.append(f'dateAnnounced <= "{date_announced_lte}"')
        if date_announced_gt is not None:
            filter_params.append(f'dateAnnounced > "{date_announced_gt}"')
        if date_announced_gte is not None:
            filter_params.append(f'dateAnnounced >= "{date_announced_gte}"')
        filter_params.append(list_to_filter("yearAnnounced", year_announced))
        filter_params.append(
            list_to_filter("datePermittingCompletion", date_permitting_completion)
        )
        if date_permitting_completion_lt is not None:
            filter_params.append(
                f'datePermittingCompletion < "{date_permitting_completion_lt}"'
            )
        if date_permitting_completion_lte is not None:
            filter_params.append(
                f'datePermittingCompletion <= "{date_permitting_completion_lte}"'
            )
        if date_permitting_completion_gt is not None:
            filter_params.append(
                f'datePermittingCompletion > "{date_permitting_completion_gt}"'
            )
        if date_permitting_completion_gte is not None:
            filter_params.append(
                f'datePermittingCompletion >= "{date_permitting_completion_gte}"'
            )
        filter_params.append(list_to_filter("dateFinanced", date_financed))
        if date_financed_lt is not None:
            filter_params.append(f'dateFinanced < "{date_financed_lt}"')
        if date_financed_lte is not None:
            filter_params.append(f'dateFinanced <= "{date_financed_lte}"')
        if date_financed_gt is not None:
            filter_params.append(f'dateFinanced > "{date_financed_gt}"')
        if date_financed_gte is not None:
            filter_params.append(f'dateFinanced >= "{date_financed_gte}"')
        filter_params.append(list_to_filter("dateConstruction", date_construction))
        if date_construction_lt is not None:
            filter_params.append(f'dateConstruction < "{date_construction_lt}"')
        if date_construction_lte is not None:
            filter_params.append(f'dateConstruction <= "{date_construction_lte}"')
        if date_construction_gt is not None:
            filter_params.append(f'dateConstruction > "{date_construction_gt}"')
        if date_construction_gte is not None:
            filter_params.append(f'dateConstruction >= "{date_construction_gte}"')
        filter_params.append(list_to_filter("dateCompleted", date_completed))
        if date_completed_lt is not None:
            filter_params.append(f'dateCompleted < "{date_completed_lt}"')
        if date_completed_lte is not None:
            filter_params.append(f'dateCompleted <= "{date_completed_lte}"')
        if date_completed_gt is not None:
            filter_params.append(f'dateCompleted > "{date_completed_gt}"')
        if date_completed_gte is not None:
            filter_params.append(f'dateCompleted >= "{date_completed_gte}"')
        filter_params.append(list_to_filter("dateOnline", date_online))
        if date_online_lt is not None:
            filter_params.append(f'dateOnline < "{date_online_lt}"')
        if date_online_lte is not None:
            filter_params.append(f'dateOnline <= "{date_online_lte}"')
        if date_online_gt is not None:
            filter_params.append(f'dateOnline > "{date_online_gt}"')
        if date_online_gte is not None:
            filter_params.append(f'dateOnline >= "{date_online_gte}"')
        filter_params.append(list_to_filter("yearOnline", year_online))
        filter_params.append(list_to_filter("dateOffline", date_offline))
        if date_offline_lt is not None:
            filter_params.append(f'dateOffline < "{date_offline_lt}"')
        if date_offline_lte is not None:
            filter_params.append(f'dateOffline <= "{date_offline_lte}"')
        if date_offline_gt is not None:
            filter_params.append(f'dateOffline > "{date_offline_gt}"')
        if date_offline_gte is not None:
            filter_params.append(f'dateOffline >= "{date_offline_gte}"')
        filter_params.append(list_to_filter("yearOffline", year_offline))
        filter_params.append(list_to_filter("investmentCurrency", investment_currency))
        filter_params.append(list_to_filter("investmentValue", investment_value))
        filter_params.append(list_to_filter("investmentUSDValue", investment_usd_value))
        filter_params.append(list_to_filter("financingCurrency", financing_currency))
        filter_params.append(list_to_filter("financingValue", financing_value))
        filter_params.append(list_to_filter("financingUSDValue", financing_usd_value))
        filter_params.append(list_to_filter("financingProvider", financing_provider))
        filter_params.append(list_to_filter("fundingCurrency", funding_currency))
        filter_params.append(list_to_filter("fundingValue", funding_value))
        filter_params.append(list_to_filter("fundingUSDValue", funding_usd_value))
        filter_params.append(list_to_filter("fundingProvider", funding_provider))
        filter_params.append(
            list_to_filter("projectSPVCompanyName", project_spv_company_name)
        )
        filter_params.append(list_to_filter("developer", developer))
        filter_params.append(list_to_filter("operator", operator))
        filter_params.append(list_to_filter("epcContractor", epc_contractor))
        filter_params.append(list_to_filter("feedContractor", feed_contractor))
        filter_params.append(list_to_filter("oandMContractor", oand_m_contractor))
        filter_params.append(
            list_to_filter("oandMContractStartDate", oand_m_contract_start_date)
        )
        if oand_m_contract_start_date_lt is not None:
            filter_params.append(
                f'oandMContractStartDate < "{oand_m_contract_start_date_lt}"'
            )
        if oand_m_contract_start_date_lte is not None:
            filter_params.append(
                f'oandMContractStartDate <= "{oand_m_contract_start_date_lte}"'
            )
        if oand_m_contract_start_date_gt is not None:
            filter_params.append(
                f'oandMContractStartDate > "{oand_m_contract_start_date_gt}"'
            )
        if oand_m_contract_start_date_gte is not None:
            filter_params.append(
                f'oandMContractStartDate >= "{oand_m_contract_start_date_gte}"'
            )
        filter_params.append(list_to_filter("oandMDurationYear", oand_m_duration_year))
        filter_params.append(
            list_to_filter("oandMContractEndDate", oand_m_contract_end_date)
        )
        if oand_m_contract_end_date_lt is not None:
            filter_params.append(
                f'oandMContractEndDate < "{oand_m_contract_end_date_lt}"'
            )
        if oand_m_contract_end_date_lte is not None:
            filter_params.append(
                f'oandMContractEndDate <= "{oand_m_contract_end_date_lte}"'
            )
        if oand_m_contract_end_date_gt is not None:
            filter_params.append(
                f'oandMContractEndDate > "{oand_m_contract_end_date_gt}"'
            )
        if oand_m_contract_end_date_gte is not None:
            filter_params.append(
                f'oandMContractEndDate >= "{oand_m_contract_end_date_gte}"'
            )
        filter_params.append(list_to_filter("primaryOwner", primary_owner))
        filter_params.append(list_to_filter("primaryOwnerShare", primary_owner_share))
        filter_params.append(list_to_filter("otherOwner", other_owner))
        filter_params.append(list_to_filter("legacyOwner", legacy_owner))
        filter_params.append(list_to_filter("createdTime", created_time))
        if created_time_lt is not None:
            filter_params.append(f'createdTime < "{created_time_lt}"')
        if created_time_lte is not None:
            filter_params.append(f'createdTime <= "{created_time_lte}"')
        if created_time_gt is not None:
            filter_params.append(f'createdTime > "{created_time_gt}"')
        if created_time_gte is not None:
            filter_params.append(f'createdTime >= "{created_time_gte}"')
        filter_params.append(list_to_filter("modifiedTime", modified_time))
        if modified_time_lt is not None:
            filter_params.append(f'modifiedTime < "{modified_time_lt}"')
        if modified_time_lte is not None:
            filter_params.append(f'modifiedTime <= "{modified_time_lte}"')
        if modified_time_gt is not None:
            filter_params.append(f'modifiedTime > "{modified_time_gt}"')
        if modified_time_gte is not None:
            filter_params.append(f'modifiedTime >= "{modified_time_gte}"')
        filter_params = [fp for fp in filter_params if fp != ""]
        if filter_exp is None:
            filter_exp = " AND ".join(filter_params)
        elif filter_params:
            filter_exp = " AND ".join(filter_params) + " AND (" + filter_exp + ")"
        params = {"page": page, "pageSize": page_size, "filter": filter_exp}
        return get_data(
            path="analytics/cet/projects/v1/bioenergy",
            params=params,
            df_fn=self._convert_to_df,
            raw=raw,
            paginate=paginate,
        )

    def get_all_clean_power(
        self,
        *,
        project_name: Optional[Union[list[str], Series[str], str]] = None,
        project_name_native: Optional[Union[list[str], Series[str], str]] = None,
        project_phase: Optional[Union[list[str], Series[str], str]] = None,
        project_name_full: Optional[Union[list[str], Series[str], str]] = None,
        record_id: Optional[Union[list[str], Series[str], str]] = None,
        technology: Optional[Union[list[str], Series[str], str]] = None,
        technology_major: Optional[Union[list[str], Series[str], str]] = None,
        technologies_present: Optional[Union[list[str], Series[str], str]] = None,
        is_hybrid_project: Optional[Union[list[str], Series[str], str]] = None,
        tender_name: Optional[Union[list[str], Series[str], str]] = None,
        is_tendered_project: Optional[Union[list[str], Series[str], str]] = None,
        geography: Optional[Union[list[str], Series[str], str]] = None,
        iso_rto_region: Optional[Union[list[str], Series[str], str]] = None,
        region_minor: Optional[Union[list[str], Series[str], str]] = None,
        region_major: Optional[Union[list[str], Series[str], str]] = None,
        state_province: Optional[Union[list[str], Series[str], str]] = None,
        city_county: Optional[Union[list[str], Series[str], str]] = None,
        latitude: Optional[Union[list[str], Series[str], str]] = None,
        longitude: Optional[Union[list[str], Series[str], str]] = None,
        project_status: Optional[Union[list[str], Series[str], str]] = None,
        project_status_major: Optional[Union[list[str], Series[str], str]] = None,
        project_capacity_uom: Optional[Union[list[str], Series[str], str]] = None,
        project_capacity_ac: Optional[Union[list[str], Series[str], str]] = None,
        date_announced: Optional[date] = None,
        date_announced_lt: Optional[date] = None,
        date_announced_lte: Optional[date] = None,
        date_announced_gt: Optional[date] = None,
        date_announced_gte: Optional[date] = None,
        year_announced: Optional[Union[list[str], Series[str], str]] = None,
        date_permitting_completion: Optional[date] = None,
        date_permitting_completion_lt: Optional[date] = None,
        date_permitting_completion_lte: Optional[date] = None,
        date_permitting_completion_gt: Optional[date] = None,
        date_permitting_completion_gte: Optional[date] = None,
        date_financed: Optional[date] = None,
        date_financed_lt: Optional[date] = None,
        date_financed_lte: Optional[date] = None,
        date_financed_gt: Optional[date] = None,
        date_financed_gte: Optional[date] = None,
        date_construction: Optional[date] = None,
        date_construction_lt: Optional[date] = None,
        date_construction_lte: Optional[date] = None,
        date_construction_gt: Optional[date] = None,
        date_construction_gte: Optional[date] = None,
        date_completed: Optional[date] = None,
        date_completed_lt: Optional[date] = None,
        date_completed_lte: Optional[date] = None,
        date_completed_gt: Optional[date] = None,
        date_completed_gte: Optional[date] = None,
        date_online: Optional[date] = None,
        date_online_lt: Optional[date] = None,
        date_online_lte: Optional[date] = None,
        date_online_gt: Optional[date] = None,
        date_online_gte: Optional[date] = None,
        year_online: Optional[Union[list[str], Series[str], str]] = None,
        date_offline: Optional[date] = None,
        date_offline_lt: Optional[date] = None,
        date_offline_lte: Optional[date] = None,
        date_offline_gt: Optional[date] = None,
        date_offline_gte: Optional[date] = None,
        year_offline: Optional[Union[list[str], Series[str], str]] = None,
        investment_currency: Optional[Union[list[str], Series[str], str]] = None,
        investment_value: Optional[Union[list[str], Series[str], str]] = None,
        investment_usd_value: Optional[Union[list[str], Series[str], str]] = None,
        capex_support_scheme_name: Optional[Union[list[str], Series[str], str]] = None,
        has_capex_support: Optional[Union[list[str], Series[str], str]] = None,
        financing_currency: Optional[Union[list[str], Series[str], str]] = None,
        financing_value: Optional[Union[list[str], Series[str], str]] = None,
        financing_usd_value: Optional[Union[list[str], Series[str], str]] = None,
        financing_provider: Optional[Union[list[str], Series[str], str]] = None,
        funding_currency: Optional[Union[list[str], Series[str], str]] = None,
        funding_value: Optional[Union[list[str], Series[str], str]] = None,
        funding_usd_value: Optional[Union[list[str], Series[str], str]] = None,
        funding_provider: Optional[Union[list[str], Series[str], str]] = None,
        project_spv_company_name: Optional[Union[list[str], Series[str], str]] = None,
        developer: Optional[Union[list[str], Series[str], str]] = None,
        operator: Optional[Union[list[str], Series[str], str]] = None,
        epc_contractor: Optional[Union[list[str], Series[str], str]] = None,
        oand_m_contractor: Optional[Union[list[str], Series[str], str]] = None,
        oand_m_contract_start_date: Optional[date] = None,
        oand_m_contract_start_date_lt: Optional[date] = None,
        oand_m_contract_start_date_lte: Optional[date] = None,
        oand_m_contract_start_date_gt: Optional[date] = None,
        oand_m_contract_start_date_gte: Optional[date] = None,
        oand_m_duration_year: Optional[Union[list[str], Series[str], str]] = None,
        oand_m_contract_end_date: Optional[date] = None,
        oand_m_contract_end_date_lt: Optional[date] = None,
        oand_m_contract_end_date_lte: Optional[date] = None,
        oand_m_contract_end_date_gt: Optional[date] = None,
        oand_m_contract_end_date_gte: Optional[date] = None,
        primary_owner: Optional[Union[list[str], Series[str], str]] = None,
        primary_owner_share: Optional[Union[list[str], Series[str], str]] = None,
        other_owner: Optional[Union[list[str], Series[str], str]] = None,
        legacy_owner: Optional[Union[list[str], Series[str], str]] = None,
        offtake_name: Optional[Union[list[str], Series[str], str]] = None,
        created_time: Optional[date] = None,
        created_time_lt: Optional[date] = None,
        created_time_lte: Optional[date] = None,
        created_time_gt: Optional[date] = None,
        created_time_gte: Optional[date] = None,
        modified_time: Optional[date] = None,
        modified_time_lt: Optional[date] = None,
        modified_time_lte: Optional[date] = None,
        modified_time_gt: Optional[date] = None,
        modified_time_gte: Optional[date] = None,
        filter_exp: Optional[str] = None,
        page: int = 1,
        page_size: int = 5000,
        raw: bool = False,
        paginate: bool = False,
    ) -> Union[DataFrame, Response]:
        """Get data from the all-clean-power dataset (Clean Power Projects).

        Table of key data points relating to all clean power plants, including information on location, capacity, stakeholders, technology, status and more.

        Parameters
        ----------
        project_name: Optional[Union[list[str], Series[str], str]]
            Official or publicly known name of the project. Used for project-level tracking and correlation with asset databases.
        project_name_native: Optional[Union[list[str], Series[str], str]]
            Native or local-language version of the project name, if applicable. Supports regional context and enhances recognition in non-English-speaking markets.
        project_phase: Optional[Union[list[str], Series[str], str]]
            Indicates the specific stage or phase of the project’s development, such as Phase 1, Phase 2, Pilot, or Expansion. For instance it helps differentiate between multiple phases within a single wind farm or cluster.
        project_name_full: Optional[Union[list[str], Series[str], str]]
            Extended full name of the project created by amalgamating the project name with the project phase.
        record_id: Optional[Union[list[str], Series[str], str]]
            A unique alphanumeric identifier assigned to each record using internal naming conventions. The format ensures consistency, deduplication, and cross-system integration. Each ID includes a team/source prefix (e.g., CET), a technology tag (e.g., ESS, WIND, PV), a concept label indicating asset type (e.g., PROJ for project, FAC for factory), and a sequential numeric code (e.g., CETPROJSMR8, CETESSFAC1194)
        technology: Optional[Union[list[str], Series[str], str]]
            The primary energy generation, storage, transmission, or conversion technology associated with the asset or facility.
        technology_major: Optional[Union[list[str], Series[str], str]]
            The top-level category representing the hierarchical parent of the specific technology. It provides a generalized classification of the asset's function within the energy system (e.g., power generation, energy storage, hydrogen production)
        technologies_present: Optional[Union[list[str], Series[str], str]]
            Field listing all technologies deployed within the hybrid project (e.g., Wind, Solar, Energy Storage, Hydrogen). Enables multi-technology tracking and categorization.
        is_hybrid_project: Optional[Union[list[str], Series[str], str]]
            Binary flag (Yes/No) indicating whether the project integrates multiple technologies (e.g., wind-solar hybrid, wind-storage hybrid). Used to identify hybridization in project architecture.
        tender_name: Optional[Union[list[str], Series[str], str]]
            Name of the tender associated with the project.
        is_tendered_project: Optional[Union[list[str], Series[str], str]]
            Indicator of whether the project has gone through a formal tendering process.
        geography: Optional[Union[list[str], Series[str], str]]
            Official S&P Global Ontology classification for geography and regions
        iso_rto_region: Optional[Union[list[str], Series[str], str]]
            Indicates the Independent System Operator (ISO) or Regional Transmission Organization (RTO) jurisdiction the project falls under. Primarily used for U.S.-based projects to classify grid connectivity zones such as PJM, ERCOT, MISO, CAISO, etc. Enables transmission-level segmentation and regulatory analysis.
        region_minor: Optional[Union[list[str], Series[str], str]]
            Subregional grouping derived from Geography to enable structured aggregation and analysis. Examples: Southeast Asia, Central Europe, East Africa.
        region_major: Optional[Union[list[str], Series[str], str]]
            High-level macro-region associated with the Geography, used for global rollups and strategic segmentation. Examples: Asia Pacific, Europe, Middle East & Africa, Americas.
        state_province: Optional[Union[list[str], Series[str], str]]
            Name of the state, province, or equivalent first-level administrative division associated with the geography.
        city_county: Optional[Union[list[str], Series[str], str]]
            Name of the city, municipality, or county where the entity (e.g., factory, plant, project site) is located.
        latitude: Optional[Union[list[str], Series[str], str]]
            Latitude coordinate of the asset location, stored in decimal format.
        longitude: Optional[Union[list[str], Series[str], str]]
            Longitude coordinate of the factory location, stored in decimal format.
        project_status: Optional[Union[list[str], Series[str], str]]
            Granular lifecycle status of the project based on public disclosures or internal tracking. Values reflect specific development stages such as “Announced,” “Permitted,” “Under Construction,” “Operational,” or “Decommissioned.” Serves as the base for categorization into broader lifecycle groups.
        project_status_major: Optional[Union[list[str], Series[str], str]]
            Standardized parent category that groups granular project statuses into broader lifecycle stages such as “Planned,” “Construction,” “Operating,” or “Retired.” Used for simplified filtering and high-level comparison across technologies and geographies.
        project_capacity_uom: Optional[Union[list[str], Series[str], str]]
            Reference to the official S&P Global Ontology unit of measure (e.g., megawatts, metric tons).
        project_capacity_ac: Optional[Union[list[str], Series[str], str]]
            Total installed or planned project capacity measured in megawatts (MW), using the alternating current (AC) rating. This field reflects the grid-facing capacity and is used including in interconnection planning, and capacity market analysis.
        date_announced: Optional[date]
            Full date when the entity (e.g., factory, asset, equipment supply contract, or project) was publicly announced or disclosed by a stakeholder. (DD/MM/YYYY)
        date_announced_lt: Optional[date]
            Filter records where date announced is less than the supplied date.
        date_announced_lte: Optional[date]
            Filter records where date announced is less than or equal to the supplied date.
        date_announced_gt: Optional[date]
            Filter records where date announced is greater than the supplied date.
        date_announced_gte: Optional[date]
            Filter records where date announced is greater than or equal to the supplied date.
        year_announced: Optional[Union[list[str], Series[str], str]]
            Calendar year in which the entity (e.g., factory, asset, equipment supply contract, or project) was publicly announced. (YYYY)
        date_permitting_completion: Optional[date]
            Full date when the project completed all required permitting or regulatory approvals. Indicates regulatory readiness to proceed to financing or construction. (MM/DD/YYYY)
        date_permitting_completion_lt: Optional[date]
            Filter records where date permitting completion is less than the supplied date.
        date_permitting_completion_lte: Optional[date]
            Filter records where date permitting completion is less than or equal to the supplied date.
        date_permitting_completion_gt: Optional[date]
            Filter records where date permitting completion is greater than the supplied date.
        date_permitting_completion_gte: Optional[date]
            Filter records where date permitting completion is greater than or equal to the supplied date.
        date_financed: Optional[date]
            Full date when the project achieved financial close or secured binding financing commitments. Used to mark the start of execution phase. (MM/DD/YYYY)
        date_financed_lt: Optional[date]
            Filter records where date financed is less than the supplied date.
        date_financed_lte: Optional[date]
            Filter records where date financed is less than or equal to the supplied date.
        date_financed_gt: Optional[date]
            Filter records where date financed is greater than the supplied date.
        date_financed_gte: Optional[date]
            Filter records where date financed is greater than or equal to the supplied date.
        date_construction: Optional[date]
            Full date when construction or physical build-out of the entity (e.g., factory, asset, project) commenced. Typically marks the start of civil works or infrastructure installation. (DD/MM/YYYY)
        date_construction_lt: Optional[date]
            Filter records where date construction is less than the supplied date.
        date_construction_lte: Optional[date]
            Filter records where date construction is less than or equal to the supplied date.
        date_construction_gt: Optional[date]
            Filter records where date construction is greater than the supplied date.
        date_construction_gte: Optional[date]
            Filter records where date construction is greater than or equal to the supplied date.
        date_completed: Optional[date]
            Full date when major construction activities for the project were completed. May precede grid interconnection or commissioning. (MM/DD/YYYY)
        date_completed_lt: Optional[date]
            Filter records where date completed is less than the supplied date.
        date_completed_lte: Optional[date]
            Filter records where date completed is less than or equal to the supplied date.
        date_completed_gt: Optional[date]
            Filter records where date completed is greater than the supplied date.
        date_completed_gte: Optional[date]
            Filter records where date completed is greater than or equal to the supplied date.
        date_online: Optional[date]
            Full date when the project was commissioned and began generating power or delivering product or equipment. Used to confirm the start date for commercial operations.
        date_online_lt: Optional[date]
            Filter records where date online is less than the supplied date.
        date_online_lte: Optional[date]
            Filter records where date online is less than or equal to the supplied date.
        date_online_gt: Optional[date]
            Filter records where date online is greater than the supplied date.
        date_online_gte: Optional[date]
            Filter records where date online is greater than or equal to the supplied date.
        year_online: Optional[Union[list[str], Series[str], str]]
            Calendar year in which the entity (e.g., factory, asset, project) became operational or entered into service. (YYYY)
        date_offline: Optional[date]
            Full date when the entity (e.g., factory, asset, project) ceased operations, was decommissioned, or formally retired. (DD/MM/YYYY)
        date_offline_lt: Optional[date]
            Filter records where date offline is less than the supplied date.
        date_offline_lte: Optional[date]
            Filter records where date offline is less than or equal to the supplied date.
        date_offline_gt: Optional[date]
            Filter records where date offline is greater than the supplied date.
        date_offline_gte: Optional[date]
            Filter records where date offline is greater than or equal to the supplied date.
        year_offline: Optional[Union[list[str], Series[str], str]]
            Calendar year in which the entity (e.g., factory, asset, project) ceased operations, was decommissioned, or formally retired. (YYYY)
        investment_currency: Optional[Union[list[str], Series[str], str]]
            Reference to the official currency associated with the total investment value.
        investment_value: Optional[Union[list[str], Series[str], str]]
            Total investment value associated with the entity, expressed in the designated investment currency. Represents capital expenditure for establishment, procurement, or expansion activities.
        investment_usd_value: Optional[Union[list[str], Series[str], str]]
            Total investment value associated with the entity, expressed in the designated investment currency. Represents capital expenditure for establishment, procurement, or expansion activities.
        capex_support_scheme_name: Optional[Union[list[str], Series[str], str]]
            Name of the capital expenditure (CapEx) support scheme under which the project is funded or incentivized.
        has_capex_support: Optional[Union[list[str], Series[str], str]]
            Binary flag (Yes/No) indicating whether the project receives any capital expenditure (CAPEX) support
        financing_currency: Optional[Union[list[str], Series[str], str]]
            Reference to the official currency associated with the total investment value.
        financing_value: Optional[Union[list[str], Series[str], str]]
            Total financing value associated with the entity, expressed in the designated financing currency. Represents debt-based or repayable capital secured for construction, development, or procurement activities.
        financing_usd_value: Optional[Union[list[str], Series[str], str]]
            Total financing value associated with the entity, expressed in the designated financing currency. Represents debt-based or repayable capital secured for construction, development, or procurement activities.
        financing_provider: Optional[Union[list[str], Series[str], str]]
            Name of the company or financial institution providing financing for the entity (e.g., factory, port, or project). Represents a source of repayable capital such as loans, credit facilities, or structured finance instruments.
        funding_currency: Optional[Union[list[str], Series[str], str]]
            Reference to the official currency associated with the total funding value.
        funding_value: Optional[Union[list[str], Series[str], str]]
            Total funding value associated with the entity, expressed in the designated funding currency. Represents non-repayable capital received through grants, subsidies, or public programs that do not require financial return.
        funding_usd_value: Optional[Union[list[str], Series[str], str]]
            Total funding value associated with the entity, expressed in the designated funding currency. Represents non-repayable capital received through grants, subsidies, or public programs that do not require financial return.
        funding_provider: Optional[Union[list[str], Series[str], str]]
            Name of the organization or agency providing funding for the entity (e.g., factory, port, or project). Represents a source of non-repayable capital such as grants, subsidies, or public incentive programs.
        project_spv_company_name: Optional[Union[list[str], Series[str], str]]
            Name of the Special Purpose Vehicle (SPV) company established specifically for the development, ownership, or operation of the project. SPVs are commonly used for isolating project risks and facilitating financing structures.
        developer: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies responsible for developing the entity (e.g., project, factory, or asset). This field captures the entity that led or coordinated the development process.
        operator: Optional[Union[list[str], Series[str], str]]
            Name of the company responsible for operating the entity (e.g., factory, project, port). This entity oversees day-to-day management, execution, and operational activities.
        epc_contractor: Optional[Union[list[str], Series[str], str]]
            Name of the Engineering, Procurement, and Construction (EPC) contractor responsible for executing the project. This entity oversees turnkey delivery of the infrastructure.
        oand_m_contractor: Optional[Union[list[str], Series[str], str]]
            Name of the company responsible for operations and maintenance (O&M) of the project. This entity manages day-to-day functioning, repairs, and ongoing performance.
        oand_m_contract_start_date: Optional[date]
            Full date when the operations and maintenance contract is scheduled to begin or was initiated. Used to establish the operational responsibility timeline. (MM/DD/YYYY)
        oand_m_contract_start_date_lt: Optional[date]
            Filter records where oand m contract start date is less than the supplied date.
        oand_m_contract_start_date_lte: Optional[date]
            Filter records where oand m contract start date is less than or equal to the supplied date.
        oand_m_contract_start_date_gt: Optional[date]
            Filter records where oand m contract start date is greater than the supplied date.
        oand_m_contract_start_date_gte: Optional[date]
            Filter records where oand m contract start date is greater than or equal to the supplied date.
        oand_m_duration_year: Optional[Union[list[str], Series[str], str]]
            Duration (in years) of the operations and maintenance (O&M) contract.
        oand_m_contract_end_date: Optional[date]
            Full date when the operations and maintenance (O&M) contract is scheduled to end. Calculated by adding the duration in years to the contract start date. (MM/DD/YYYY)
        oand_m_contract_end_date_lt: Optional[date]
            Filter records where oand m contract end date is less than the supplied date.
        oand_m_contract_end_date_lte: Optional[date]
            Filter records where oand m contract end date is less than or equal to the supplied date.
        oand_m_contract_end_date_gt: Optional[date]
            Filter records where oand m contract end date is greater than the supplied date.
        oand_m_contract_end_date_gte: Optional[date]
            Filter records where oand m contract end date is greater than or equal to the supplied date.
        primary_owner: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies designated as the primary owner of the entity (e.g., factory, port, or project). This entity is allocated a share of the associated capacity and typically plays a lead role in development, operation, or strategic control.
        primary_owner_share: Optional[Union[list[str], Series[str], str]]
            Comma-separated numeric values indicating the ownership share (%) allocated to each primary owner of the entity (e.g., factory, port, or project). The order of values must match the order of primary owners listed. Field may be left blank if ownership is equally distributed or unknown.
        other_owner: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies identified as secondary owners or stakeholders in the entity (e.g., factory, port, or project). These entities do not receive any allocation of the associated capacity but may participate in development, financing, or shared control.
        legacy_owner: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies previously designated as owner(s) of the entity (e.g., factory, port, or project). Used to capture historical ownership information no longer active in the current period.
        offtake_name: Optional[Union[list[str], Series[str], str]]
            Name assigned to the offtake contract. Includes distinguishing details to uniquely identify the contract
        created_time: Optional[date]
            Timestamp indicating when the factory record was first created in the system. Important for version tracking, internal audits, and source accountability.
        created_time_lt: Optional[date]
            Filter records where created time is less than the supplied date.
        created_time_lte: Optional[date]
            Filter records where created time is less than or equal to the supplied date.
        created_time_gt: Optional[date]
            Filter records where created time is greater than the supplied date.
        created_time_gte: Optional[date]
            Filter records where created time is greater than or equal to the supplied date.
        modified_time: Optional[date]
            Timestamp of the most recent update made to the factory record. Ensures traceability of changes.
        modified_time_lt: Optional[date]
            Filter records where modified time is less than the supplied date.
        modified_time_lte: Optional[date]
            Filter records where modified time is less than or equal to the supplied date.
        modified_time_gt: Optional[date]
            Filter records where modified time is greater than the supplied date.
        modified_time_gte: Optional[date]
            Filter records where modified time is greater than or equal to the supplied date.
        filter_exp: Optional[str]
            Optional filter expression appended to filters generated from the other arguments.
        page: int
            Page number to retrieve.
        page_size: int
            Maximum number of records to retrieve per page.
        raw: bool
            When True, return the raw requests Response instead of a DataFrame.
        paginate: bool
            When True, retrieve all available pages.

        Returns
        -------
        DataFrame or Response
            A normalized pandas DataFrame, or the raw response when ``raw=True``."""
        filter_params: list[str] = []
        filter_params.append(list_to_filter("projectName", project_name))
        filter_params.append(list_to_filter("projectNameNative", project_name_native))
        filter_params.append(list_to_filter("projectPhase", project_phase))
        filter_params.append(list_to_filter("projectNameFull", project_name_full))
        filter_params.append(list_to_filter("recordID", record_id))
        filter_params.append(list_to_filter("technology", technology))
        filter_params.append(list_to_filter("technologyMajor", technology_major))
        filter_params.append(
            list_to_filter("technologiesPresent", technologies_present)
        )
        filter_params.append(list_to_filter("isHybridProject", is_hybrid_project))
        filter_params.append(list_to_filter("tenderName", tender_name))
        filter_params.append(list_to_filter("isTenderedProject", is_tendered_project))
        filter_params.append(list_to_filter("geography", geography))
        filter_params.append(list_to_filter("isoRtoRegion", iso_rto_region))
        filter_params.append(list_to_filter("regionMinor", region_minor))
        filter_params.append(list_to_filter("regionMajor", region_major))
        filter_params.append(list_to_filter("stateProvince", state_province))
        filter_params.append(list_to_filter("cityCounty", city_county))
        filter_params.append(list_to_filter("latitude", latitude))
        filter_params.append(list_to_filter("longitude", longitude))
        filter_params.append(list_to_filter("projectStatus", project_status))
        filter_params.append(list_to_filter("projectStatusMajor", project_status_major))
        filter_params.append(list_to_filter("projectCapacityUOM", project_capacity_uom))
        filter_params.append(list_to_filter("projectCapacityAC", project_capacity_ac))
        filter_params.append(list_to_filter("dateAnnounced", date_announced))
        if date_announced_lt is not None:
            filter_params.append(f'dateAnnounced < "{date_announced_lt}"')
        if date_announced_lte is not None:
            filter_params.append(f'dateAnnounced <= "{date_announced_lte}"')
        if date_announced_gt is not None:
            filter_params.append(f'dateAnnounced > "{date_announced_gt}"')
        if date_announced_gte is not None:
            filter_params.append(f'dateAnnounced >= "{date_announced_gte}"')
        filter_params.append(list_to_filter("yearAnnounced", year_announced))
        filter_params.append(
            list_to_filter("datePermittingCompletion", date_permitting_completion)
        )
        if date_permitting_completion_lt is not None:
            filter_params.append(
                f'datePermittingCompletion < "{date_permitting_completion_lt}"'
            )
        if date_permitting_completion_lte is not None:
            filter_params.append(
                f'datePermittingCompletion <= "{date_permitting_completion_lte}"'
            )
        if date_permitting_completion_gt is not None:
            filter_params.append(
                f'datePermittingCompletion > "{date_permitting_completion_gt}"'
            )
        if date_permitting_completion_gte is not None:
            filter_params.append(
                f'datePermittingCompletion >= "{date_permitting_completion_gte}"'
            )
        filter_params.append(list_to_filter("dateFinanced", date_financed))
        if date_financed_lt is not None:
            filter_params.append(f'dateFinanced < "{date_financed_lt}"')
        if date_financed_lte is not None:
            filter_params.append(f'dateFinanced <= "{date_financed_lte}"')
        if date_financed_gt is not None:
            filter_params.append(f'dateFinanced > "{date_financed_gt}"')
        if date_financed_gte is not None:
            filter_params.append(f'dateFinanced >= "{date_financed_gte}"')
        filter_params.append(list_to_filter("dateConstruction", date_construction))
        if date_construction_lt is not None:
            filter_params.append(f'dateConstruction < "{date_construction_lt}"')
        if date_construction_lte is not None:
            filter_params.append(f'dateConstruction <= "{date_construction_lte}"')
        if date_construction_gt is not None:
            filter_params.append(f'dateConstruction > "{date_construction_gt}"')
        if date_construction_gte is not None:
            filter_params.append(f'dateConstruction >= "{date_construction_gte}"')
        filter_params.append(list_to_filter("dateCompleted", date_completed))
        if date_completed_lt is not None:
            filter_params.append(f'dateCompleted < "{date_completed_lt}"')
        if date_completed_lte is not None:
            filter_params.append(f'dateCompleted <= "{date_completed_lte}"')
        if date_completed_gt is not None:
            filter_params.append(f'dateCompleted > "{date_completed_gt}"')
        if date_completed_gte is not None:
            filter_params.append(f'dateCompleted >= "{date_completed_gte}"')
        filter_params.append(list_to_filter("dateOnline", date_online))
        if date_online_lt is not None:
            filter_params.append(f'dateOnline < "{date_online_lt}"')
        if date_online_lte is not None:
            filter_params.append(f'dateOnline <= "{date_online_lte}"')
        if date_online_gt is not None:
            filter_params.append(f'dateOnline > "{date_online_gt}"')
        if date_online_gte is not None:
            filter_params.append(f'dateOnline >= "{date_online_gte}"')
        filter_params.append(list_to_filter("yearOnline", year_online))
        filter_params.append(list_to_filter("dateOffline", date_offline))
        if date_offline_lt is not None:
            filter_params.append(f'dateOffline < "{date_offline_lt}"')
        if date_offline_lte is not None:
            filter_params.append(f'dateOffline <= "{date_offline_lte}"')
        if date_offline_gt is not None:
            filter_params.append(f'dateOffline > "{date_offline_gt}"')
        if date_offline_gte is not None:
            filter_params.append(f'dateOffline >= "{date_offline_gte}"')
        filter_params.append(list_to_filter("yearOffline", year_offline))
        filter_params.append(list_to_filter("investmentCurrency", investment_currency))
        filter_params.append(list_to_filter("investmentValue", investment_value))
        filter_params.append(list_to_filter("investmentUSDValue", investment_usd_value))
        filter_params.append(
            list_to_filter("capexSupportSchemeName", capex_support_scheme_name)
        )
        filter_params.append(list_to_filter("hasCapexSupport", has_capex_support))
        filter_params.append(list_to_filter("financingCurrency", financing_currency))
        filter_params.append(list_to_filter("financingValue", financing_value))
        filter_params.append(list_to_filter("financingUSDValue", financing_usd_value))
        filter_params.append(list_to_filter("financingProvider", financing_provider))
        filter_params.append(list_to_filter("fundingCurrency", funding_currency))
        filter_params.append(list_to_filter("fundingValue", funding_value))
        filter_params.append(list_to_filter("fundingUSDValue", funding_usd_value))
        filter_params.append(list_to_filter("fundingProvider", funding_provider))
        filter_params.append(
            list_to_filter("projectSPVCompanyName", project_spv_company_name)
        )
        filter_params.append(list_to_filter("developer", developer))
        filter_params.append(list_to_filter("operator", operator))
        filter_params.append(list_to_filter("epcContractor", epc_contractor))
        filter_params.append(list_to_filter("oandMContractor", oand_m_contractor))
        filter_params.append(
            list_to_filter("oandMContractStartDate", oand_m_contract_start_date)
        )
        if oand_m_contract_start_date_lt is not None:
            filter_params.append(
                f'oandMContractStartDate < "{oand_m_contract_start_date_lt}"'
            )
        if oand_m_contract_start_date_lte is not None:
            filter_params.append(
                f'oandMContractStartDate <= "{oand_m_contract_start_date_lte}"'
            )
        if oand_m_contract_start_date_gt is not None:
            filter_params.append(
                f'oandMContractStartDate > "{oand_m_contract_start_date_gt}"'
            )
        if oand_m_contract_start_date_gte is not None:
            filter_params.append(
                f'oandMContractStartDate >= "{oand_m_contract_start_date_gte}"'
            )
        filter_params.append(list_to_filter("oandMDurationYear", oand_m_duration_year))
        filter_params.append(
            list_to_filter("oandMContractEndDate", oand_m_contract_end_date)
        )
        if oand_m_contract_end_date_lt is not None:
            filter_params.append(
                f'oandMContractEndDate < "{oand_m_contract_end_date_lt}"'
            )
        if oand_m_contract_end_date_lte is not None:
            filter_params.append(
                f'oandMContractEndDate <= "{oand_m_contract_end_date_lte}"'
            )
        if oand_m_contract_end_date_gt is not None:
            filter_params.append(
                f'oandMContractEndDate > "{oand_m_contract_end_date_gt}"'
            )
        if oand_m_contract_end_date_gte is not None:
            filter_params.append(
                f'oandMContractEndDate >= "{oand_m_contract_end_date_gte}"'
            )
        filter_params.append(list_to_filter("primaryOwner", primary_owner))
        filter_params.append(list_to_filter("primaryOwnerShare", primary_owner_share))
        filter_params.append(list_to_filter("otherOwner", other_owner))
        filter_params.append(list_to_filter("legacyOwner", legacy_owner))
        filter_params.append(list_to_filter("offtakeName", offtake_name))
        filter_params.append(list_to_filter("createdTime", created_time))
        if created_time_lt is not None:
            filter_params.append(f'createdTime < "{created_time_lt}"')
        if created_time_lte is not None:
            filter_params.append(f'createdTime <= "{created_time_lte}"')
        if created_time_gt is not None:
            filter_params.append(f'createdTime > "{created_time_gt}"')
        if created_time_gte is not None:
            filter_params.append(f'createdTime >= "{created_time_gte}"')
        filter_params.append(list_to_filter("modifiedTime", modified_time))
        if modified_time_lt is not None:
            filter_params.append(f'modifiedTime < "{modified_time_lt}"')
        if modified_time_lte is not None:
            filter_params.append(f'modifiedTime <= "{modified_time_lte}"')
        if modified_time_gt is not None:
            filter_params.append(f'modifiedTime > "{modified_time_gt}"')
        if modified_time_gte is not None:
            filter_params.append(f'modifiedTime >= "{modified_time_gte}"')
        filter_params = [fp for fp in filter_params if fp != ""]
        if filter_exp is None:
            filter_exp = " AND ".join(filter_params)
        elif filter_params:
            filter_exp = " AND ".join(filter_params) + " AND (" + filter_exp + ")"
        params = {"page": page, "pageSize": page_size, "filter": filter_exp}
        return get_data(
            path="analytics/cet/projects/v1/all-clean-power",
            params=params,
            df_fn=self._convert_to_df,
            raw=raw,
            paginate=paginate,
        )

    def get_companies(
        self,
        *,
        record_id: Optional[Union[list[str], Series[str], str]] = None,
        project_name_full: Optional[Union[list[str], Series[str], str]] = None,
        technology: Optional[Union[list[str], Series[str], str]] = None,
        technology_major: Optional[Union[list[str], Series[str], str]] = None,
        geography: Optional[Union[list[str], Series[str], str]] = None,
        iso_rto_region: Optional[Union[list[str], Series[str], str]] = None,
        region_minor: Optional[Union[list[str], Series[str], str]] = None,
        region_major: Optional[Union[list[str], Series[str], str]] = None,
        latitude: Optional[Union[list[str], Series[str], str]] = None,
        longitude: Optional[Union[list[str], Series[str], str]] = None,
        project_status: Optional[Union[list[str], Series[str], str]] = None,
        project_status_major: Optional[Union[list[str], Series[str], str]] = None,
        date_online: Optional[date] = None,
        date_online_lt: Optional[date] = None,
        date_online_lte: Optional[date] = None,
        date_online_gt: Optional[date] = None,
        date_online_gte: Optional[date] = None,
        year_online: Optional[Union[list[str], Series[str], str]] = None,
        company: Optional[Union[list[str], Series[str], str]] = None,
        company_headquarters_geography: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        company_role: Optional[Union[list[str], Series[str], str]] = None,
        metric: Optional[Union[list[str], Series[str], str]] = None,
        unit_of_measurement: Optional[Union[list[str], Series[str], str]] = None,
        project_capacity_total: Optional[Union[list[str], Series[str], str]] = None,
        project_capacity_shared: Optional[Union[list[str], Series[str], str]] = None,
        filter_exp: Optional[str] = None,
        page: int = 1,
        page_size: int = 5000,
        raw: bool = False,
        paginate: bool = False,
    ) -> Union[DataFrame, Response]:
        """Get data from the companies dataset (Clean Energy Project Companies).

        Table of key data points relating to companies involved in clean energy projects.

        Parameters
        ----------
        record_id: Optional[Union[list[str], Series[str], str]]
            A unique alphanumeric identifier assigned to each record using internal naming conventions. The format ensures consistency, deduplication, and cross-system integration. Each ID includes a team/source prefix (e.g., CET), a technology tag (e.g., ESS, WIND, PV), a concept label indicating asset type (e.g., PROJ for project, FAC for factory), and a sequential numeric code (e.g., CETPROJSMR8, CETESSFAC1194)
        project_name_full: Optional[Union[list[str], Series[str], str]]
            Extended full name of the project created by amalgamating the project name with the project phase.
        technology: Optional[Union[list[str], Series[str], str]]
            The primary energy generation, storage, transmission, or conversion technology associated with the asset or facility.
        technology_major: Optional[Union[list[str], Series[str], str]]
            The top-level category representing the hierarchical parent of the specific technology. It provides a generalized classification of the asset's function within the energy system (e.g., power generation, energy storage, hydrogen production)
        geography: Optional[Union[list[str], Series[str], str]]
            Official S&P Global Ontology classification for geography and regions
        iso_rto_region: Optional[Union[list[str], Series[str], str]]
            Indicates the Independent System Operator (ISO) or Regional Transmission Organization (RTO) jurisdiction the project falls under. Primarily used for U.S.-based projects to classify grid connectivity zones such as PJM, ERCOT, MISO, CAISO, etc. Enables transmission-level segmentation and regulatory analysis.
        region_minor: Optional[Union[list[str], Series[str], str]]
            Subregional grouping derived from Geography to enable structured aggregation and analysis. Examples: Southeast Asia, Central Europe, East Africa.
        region_major: Optional[Union[list[str], Series[str], str]]
            High-level macro-region associated with the Geography, used for global rollups and strategic segmentation. Examples: Asia Pacific, Europe, Middle East & Africa, Americas.
        latitude: Optional[Union[list[str], Series[str], str]]
            Latitude coordinate of the asset location, stored in decimal format.
        longitude: Optional[Union[list[str], Series[str], str]]
            Longitude coordinate of the factory location, stored in decimal format.
        project_status: Optional[Union[list[str], Series[str], str]]
            Granular lifecycle status of the project based on public disclosures or internal tracking. Values reflect specific development stages such as “Announced,” “Permitted,” “Under Construction,” “Operational,” or “Decommissioned.” Serves as the base for categorization into broader lifecycle groups.
        project_status_major: Optional[Union[list[str], Series[str], str]]
            Standardized parent category that groups granular project statuses into broader lifecycle stages such as “Planned,” “Construction,” “Operating,” or “Retired.” Used for simplified filtering and high-level comparison across technologies and geographies.
        date_online: Optional[date]
            Full date when the project was commissioned and began generating power or delivering product or equipment. Used to confirm the start date for commercial operations.
        date_online_lt: Optional[date]
            Filter records where date online is less than the supplied date.
        date_online_lte: Optional[date]
            Filter records where date online is less than or equal to the supplied date.
        date_online_gt: Optional[date]
            Filter records where date online is greater than the supplied date.
        date_online_gte: Optional[date]
            Filter records where date online is greater than or equal to the supplied date.
        year_online: Optional[Union[list[str], Series[str], str]]
            Calendar year in which the entity (e.g., factory, asset, project) became operational or entered into service. (YYYY)
        company: Optional[Union[list[str], Series[str], str]]
            Name of the company involved in each project.
        company_headquarters_geography: Optional[Union[list[str], Series[str], str]]
            Headquarter location of the the company involved in the project.
        company_role: Optional[Union[list[str], Series[str], str]]
            The specific role that the company is playing in the project.
        metric: Optional[Union[list[str], Series[str], str]]
            The metric that the company's role is being measured in.
        unit_of_measurement: Optional[Union[list[str], Series[str], str]]
            The unit of measurement used to measure the company's role in.
        project_capacity_total: Optional[Union[list[str], Series[str], str]]
            The total capacity of the project (regardless of the number of companies involved or the company's specific share).
        project_capacity_shared: Optional[Union[list[str], Series[str], str]]
            The calculated share of the project that is assigned to the specific company. When there are multiple primary owners, the exact ownership shares are applied if known, otherwise the project capacity is shared equally between all owners. For other roles, the project capacity is shared equally between all companies.
        filter_exp: Optional[str]
            Optional filter expression appended to filters generated from the other arguments.
        page: int
            Page number to retrieve.
        page_size: int
            Maximum number of records to retrieve per page.
        raw: bool
            When True, return the raw requests Response instead of a DataFrame.
        paginate: bool
            When True, retrieve all available pages.

        Returns
        -------
        DataFrame or Response
            A normalized pandas DataFrame, or the raw response when ``raw=True``."""
        filter_params: list[str] = []
        filter_params.append(list_to_filter("recordID", record_id))
        filter_params.append(list_to_filter("projectNameFull", project_name_full))
        filter_params.append(list_to_filter("technology", technology))
        filter_params.append(list_to_filter("technologyMajor", technology_major))
        filter_params.append(list_to_filter("geography", geography))
        filter_params.append(list_to_filter("isoRtoRegion", iso_rto_region))
        filter_params.append(list_to_filter("regionMinor", region_minor))
        filter_params.append(list_to_filter("regionMajor", region_major))
        filter_params.append(list_to_filter("latitude", latitude))
        filter_params.append(list_to_filter("longitude", longitude))
        filter_params.append(list_to_filter("projectStatus", project_status))
        filter_params.append(list_to_filter("projectStatusMajor", project_status_major))
        filter_params.append(list_to_filter("dateOnline", date_online))
        if date_online_lt is not None:
            filter_params.append(f'dateOnline < "{date_online_lt}"')
        if date_online_lte is not None:
            filter_params.append(f'dateOnline <= "{date_online_lte}"')
        if date_online_gt is not None:
            filter_params.append(f'dateOnline > "{date_online_gt}"')
        if date_online_gte is not None:
            filter_params.append(f'dateOnline >= "{date_online_gte}"')
        filter_params.append(list_to_filter("yearOnline", year_online))
        filter_params.append(list_to_filter("company", company))
        filter_params.append(
            list_to_filter(
                "companyHeadquartersGeography", company_headquarters_geography
            )
        )
        filter_params.append(list_to_filter("companyRole", company_role))
        filter_params.append(list_to_filter("metric", metric))
        filter_params.append(list_to_filter("unitOfMeasurement", unit_of_measurement))
        filter_params.append(
            list_to_filter("projectCapacityTotal", project_capacity_total)
        )
        filter_params.append(
            list_to_filter("projectCapacityShared", project_capacity_shared)
        )
        filter_params = [fp for fp in filter_params if fp != ""]
        if filter_exp is None:
            filter_exp = " AND ".join(filter_params)
        elif filter_params:
            filter_exp = " AND ".join(filter_params) + " AND (" + filter_exp + ")"
        params = {"page": page, "pageSize": page_size, "filter": filter_exp}
        return get_data(
            path="analytics/cet/projects/v1/companies",
            params=params,
            df_fn=self._convert_to_df,
            raw=raw,
            paginate=paginate,
        )

    def get_blue_hydrogen(
        self,
        *,
        ammonia_end_use_detail: Optional[Union[list[str], Series[str], str]] = None,
        ammonia_legacy_owner: Optional[Union[list[str], Series[str], str]] = None,
        ammonia_operator: Optional[Union[list[str], Series[str], str]] = None,
        ammonia_other_owner: Optional[Union[list[str], Series[str], str]] = None,
        ammonia_plant_equipment_supplier: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        ammonia_primary_owner: Optional[Union[list[str], Series[str], str]] = None,
        hydrogen_record_id: Optional[Union[list[str], Series[str], str]] = None,
        ccus_capex_support_scheme_name: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        hydrogen_capex_support_scheme_name: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        carbon_capture_technology_supplier: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        ccus_hub_name: Optional[Union[list[str], Series[str], str]] = None,
        ccus_project_application: Optional[Union[list[str], Series[str], str]] = None,
        ccus_project_capture_lead: Optional[Union[list[str], Series[str], str]] = None,
        ccus_project_capture_technology: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        ccus_project_capture_technology_detail: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        ccus_project_carbon_use: Optional[Union[list[str], Series[str], str]] = None,
        ccus_project_carbon_use_details: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        ccus_project_offtaker_eor: Optional[Union[list[str], Series[str], str]] = None,
        ccus_project_scale: Optional[Union[list[str], Series[str], str]] = None,
        ccus_project_scope: Optional[Union[list[str], Series[str], str]] = None,
        ccus_project_source: Optional[Union[list[str], Series[str], str]] = None,
        ccus_project_storage_lead: Optional[Union[list[str], Series[str], str]] = None,
        ccus_project_storage_site_details: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        ccus_project_technology_solution: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        ccus_project_transport_lead: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        ccus_project_utilization_or_storage: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        city_county: Optional[Union[list[str], Series[str], str]] = None,
        c_o2_capture_technology: Optional[Union[list[str], Series[str], str]] = None,
        c_o2_capture_uom: Optional[Union[list[str], Series[str], str]] = None,
        c_o2_end_use_detail: Optional[Union[list[str], Series[str], str]] = None,
        created_time: Optional[date] = None,
        created_time_lt: Optional[date] = None,
        created_time_lte: Optional[date] = None,
        created_time_gt: Optional[date] = None,
        created_time_gte: Optional[date] = None,
        date_announced: Optional[date] = None,
        date_announced_lt: Optional[date] = None,
        date_announced_lte: Optional[date] = None,
        date_announced_gt: Optional[date] = None,
        date_announced_gte: Optional[date] = None,
        date_completed: Optional[date] = None,
        date_completed_lt: Optional[date] = None,
        date_completed_lte: Optional[date] = None,
        date_completed_gt: Optional[date] = None,
        date_completed_gte: Optional[date] = None,
        date_construction: Optional[date] = None,
        date_construction_lt: Optional[date] = None,
        date_construction_lte: Optional[date] = None,
        date_construction_gt: Optional[date] = None,
        date_construction_gte: Optional[date] = None,
        date_construction_estimated: Optional[date] = None,
        date_construction_estimated_lt: Optional[date] = None,
        date_construction_estimated_lte: Optional[date] = None,
        date_construction_estimated_gt: Optional[date] = None,
        date_construction_estimated_gte: Optional[date] = None,
        date_financed: Optional[date] = None,
        date_financed_lt: Optional[date] = None,
        date_financed_lte: Optional[date] = None,
        date_financed_gt: Optional[date] = None,
        date_financed_gte: Optional[date] = None,
        date_offline: Optional[date] = None,
        date_offline_lt: Optional[date] = None,
        date_offline_lte: Optional[date] = None,
        date_offline_gt: Optional[date] = None,
        date_offline_gte: Optional[date] = None,
        date_online: Optional[date] = None,
        date_online_lt: Optional[date] = None,
        date_online_lte: Optional[date] = None,
        date_online_gt: Optional[date] = None,
        date_online_gte: Optional[date] = None,
        date_permitting_completion: Optional[date] = None,
        date_permitting_completion_lt: Optional[date] = None,
        date_permitting_completion_lte: Optional[date] = None,
        date_permitting_completion_gt: Optional[date] = None,
        date_permitting_completion_gte: Optional[date] = None,
        developer: Optional[Union[list[str], Series[str], str]] = None,
        e_pc_contractor_ammonia: Optional[Union[list[str], Series[str], str]] = None,
        ccus_epc_contractor: Optional[Union[list[str], Series[str], str]] = None,
        e_pc_contractor_hydrogen: Optional[Union[list[str], Series[str], str]] = None,
        ccus_feed_contractor: Optional[Union[list[str], Series[str], str]] = None,
        hydrogen_feed_contractor: Optional[Union[list[str], Series[str], str]] = None,
        ccus_financing_currency: Optional[Union[list[str], Series[str], str]] = None,
        hydrogen_financing_currency: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        ccus_financing_provider: Optional[Union[list[str], Series[str], str]] = None,
        hydrogen_financing_provider: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        ccus_financing_value: Optional[Union[list[str], Series[str], str]] = None,
        hydrogen_financing_value: Optional[Union[list[str], Series[str], str]] = None,
        ccus_funding_currency: Optional[Union[list[str], Series[str], str]] = None,
        hydrogen_funding_currency: Optional[Union[list[str], Series[str], str]] = None,
        ccus_funding_provider: Optional[Union[list[str], Series[str], str]] = None,
        hydrogen_funding_provider: Optional[Union[list[str], Series[str], str]] = None,
        ccus_funding_value: Optional[Union[list[str], Series[str], str]] = None,
        hydrogen_funding_value: Optional[Union[list[str], Series[str], str]] = None,
        ccus_has_capex_support: Optional[Union[list[str], Series[str], str]] = None,
        hydrogen_has_capex_support: Optional[Union[list[str], Series[str], str]] = None,
        hydrogen_export_destination_geography: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        hydrogen_output_product: Optional[Union[list[str], Series[str], str]] = None,
        hydrogen_output_product_detail: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        hydrogen_primary_end_use_sector: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        hydrogen_primary_end_use_sector_detail: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        hydrogen_project_ammonia_capacity_uom_ton_per_year: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        hydrogen_project_ammonia_production_uom_ton_per_year: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        hydrogen_project_ammonia_storage_capacity_ton: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        hydrogen_project_carbon_intensity_kg_co2_per_kg_hydrogen: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        hydrogen_project_co2_capture_uom_ton_per_year: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        hydrogen_project_derivative_export_capacity_uom_ton_per_year: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        hydrogen_project_export_capacity_uom_ton_per_year: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        hydrogen_project_export_product: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        hydrogen_project_feedstock_energy: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        hydrogen_project_gas_consumption_uom_ton_per_year: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        hydrogen_project_heat_source_detail: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        hydrogen_project_hydrogen_production_per_year: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        hydrogen_project_hydrogen_production_technololgy: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        hydrogen_project_liquifier_capacity_ton_per_year: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        hydrogen_project_methanol_capacity_ton_per_year: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        hydrogen_project_methanol_production_ton_per_year: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        hydrogen_project_onsite_storage_capacity_ton: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        hydrogen_project_output_capacity_per_year: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        hydrogen_project_production_support_provider_detail: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        hydrogen_project_production_support_scheme_detail: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        hydrogen_project_production_support_value_local_per_kg_hydrogen: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        hydrogen_project_will_export: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        hydrogen_secondary_end_use_sector: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        hydrogen_secondary_end_use_sector_detail: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        hydrogen_technology: Optional[Union[list[str], Series[str], str]] = None,
        ccus_investment_currency: Optional[Union[list[str], Series[str], str]] = None,
        hydrogen_investment_currency: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        ccus_investment_value: Optional[Union[list[str], Series[str], str]] = None,
        hydrogen_investment_value: Optional[Union[list[str], Series[str], str]] = None,
        hydrogen_investment_value_local_reported: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        is_blue_hydrogen_project: Optional[Union[list[str], Series[str], str]] = None,
        is_ccus_hub: Optional[Union[list[str], Series[str], str]] = None,
        is_ccus_project_eor_present: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        is_hybrid_project: Optional[Union[list[str], Series[str], str]] = None,
        is_tendered_project: Optional[Union[list[str], Series[str], str]] = None,
        i_sorto_region: Optional[Union[list[str], Series[str], str]] = None,
        latitude: Optional[Union[list[str], Series[str], str]] = None,
        ccus_legacy_owner: Optional[Union[list[str], Series[str], str]] = None,
        longitude: Optional[Union[list[str], Series[str], str]] = None,
        modified_time: Optional[date] = None,
        modified_time_lt: Optional[date] = None,
        modified_time_lte: Optional[date] = None,
        modified_time_gt: Optional[date] = None,
        modified_time_gte: Optional[date] = None,
        ccus_oand_m_contract_end_date: Optional[date] = None,
        ccus_oand_m_contract_end_date_lt: Optional[date] = None,
        ccus_oand_m_contract_end_date_lte: Optional[date] = None,
        ccus_oand_m_contract_end_date_gt: Optional[date] = None,
        ccus_oand_m_contract_end_date_gte: Optional[date] = None,
        hydrogen_oand_m_contract_end_date: Optional[date] = None,
        hydrogen_oand_m_contract_end_date_lt: Optional[date] = None,
        hydrogen_oand_m_contract_end_date_lte: Optional[date] = None,
        hydrogen_oand_m_contract_end_date_gt: Optional[date] = None,
        hydrogen_oand_m_contract_end_date_gte: Optional[date] = None,
        ccus_oand_m_contract_start_date: Optional[date] = None,
        ccus_oand_m_contract_start_date_lt: Optional[date] = None,
        ccus_oand_m_contract_start_date_lte: Optional[date] = None,
        ccus_oand_m_contract_start_date_gt: Optional[date] = None,
        ccus_oand_m_contract_start_date_gte: Optional[date] = None,
        hydrogen_oand_m_contract_start_date: Optional[date] = None,
        hydrogen_oand_m_contract_start_date_lt: Optional[date] = None,
        hydrogen_oand_m_contract_start_date_lte: Optional[date] = None,
        hydrogen_oand_m_contract_start_date_gt: Optional[date] = None,
        hydrogen_oand_m_contract_start_date_gte: Optional[date] = None,
        ccus_oand_m_contractor: Optional[Union[list[str], Series[str], str]] = None,
        hydrogen_oand_m_contractor: Optional[Union[list[str], Series[str], str]] = None,
        ccus_oand_m_duration_year: Optional[Union[list[str], Series[str], str]] = None,
        hydrogen_oand_m_duration_year: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        offtake_name: Optional[Union[list[str], Series[str], str]] = None,
        offtaker: Optional[Union[list[str], Series[str], str]] = None,
        ccus_operator: Optional[Union[list[str], Series[str], str]] = None,
        hydrogen_operator: Optional[Union[list[str], Series[str], str]] = None,
        ccus_other_owner: Optional[Union[list[str], Series[str], str]] = None,
        hydrogen_other_owner: Optional[Union[list[str], Series[str], str]] = None,
        production_support_currency: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        ccus_primary_owner: Optional[Union[list[str], Series[str], str]] = None,
        hydrogen_primary_owner: Optional[Union[list[str], Series[str], str]] = None,
        ccus_primary_owner_share: Optional[Union[list[str], Series[str], str]] = None,
        hydrogen_primary_owner_share: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        production_support_value_local_per_kg: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        project_co2_capture_capacity_per_year: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        ccus_project_name: Optional[Union[list[str], Series[str], str]] = None,
        ccus_project_name_full: Optional[Union[list[str], Series[str], str]] = None,
        ccus_project_name_native: Optional[Union[list[str], Series[str], str]] = None,
        ccus_project_phase: Optional[Union[list[str], Series[str], str]] = None,
        hydrogen_project_phase: Optional[Union[list[str], Series[str], str]] = None,
        ccus_project_spv_company_name: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        hydrogen_project_spv_company_name: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        project_status: Optional[Union[list[str], Series[str], str]] = None,
        project_status_major: Optional[Union[list[str], Series[str], str]] = None,
        ccus_project_supply_capacity_ac: Optional[
            Union[list[str], Series[str], str]
        ] = None,
        ccus_record_id: Optional[Union[list[str], Series[str], str]] = None,
        region_major: Optional[Union[list[str], Series[str], str]] = None,
        region_minor: Optional[Union[list[str], Series[str], str]] = None,
        geography: Optional[Union[list[str], Series[str], str]] = None,
        state_province: Optional[Union[list[str], Series[str], str]] = None,
        technologies_present: Optional[Union[list[str], Series[str], str]] = None,
        technology: Optional[Union[list[str], Series[str], str]] = None,
        technology_major: Optional[Union[list[str], Series[str], str]] = None,
        tender_name: Optional[Union[list[str], Series[str], str]] = None,
        uom: Optional[Union[list[str], Series[str], str]] = None,
        year_announced: Optional[Union[list[str], Series[str], str]] = None,
        year_offline: Optional[Union[list[str], Series[str], str]] = None,
        year_online: Optional[Union[list[str], Series[str], str]] = None,
        filter_exp: Optional[str] = None,
        page: int = 1,
        page_size: int = 5000,
        raw: bool = False,
        paginate: bool = False,
    ) -> Union[DataFrame, Response]:
        """Get data from the blue-hydrogen dataset (Blue Hydrogen Projects).

        Table of key data points relating to blue hydrogen production plants, including information on location, capacity, stakeholders, technology, status and more.

        Parameters
        ----------
        ammonia_end_use_detail: Optional[Union[list[str], Series[str], str]]
            Indicates the details of the application sector targeted by the ammonia project
        ammonia_legacy_owner: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies previously designated as owner(s) of the ammonia entity (e.g., factory, port, or project). Used to capture historical ownership information no longer active in the current period.
        ammonia_operator: Optional[Union[list[str], Series[str], str]]
            Name of the company responsible for operating the ammonia entity (e.g., factory, project, port). This entity oversees day-to-day management, execution, and operational activities.
        ammonia_other_owner: Optional[Union[list[str], Series[str], str]]
            Name of additional companies or group of companies designated as owner(s) of the ammonia entity (e.g., factory, port, or project).
        ammonia_plant_equipment_supplier: Optional[Union[list[str], Series[str], str]]
            Name of the company supplying the ammonia equipment for the project. Represents the main technology provider.
        ammonia_primary_owner: Optional[Union[list[str], Series[str], str]]
            Name of the primary company responsible for operating the entity (e.g., factory, project, port). This entity oversees day-to-day management, execution, and operational activities.
        hydrogen_record_id: Optional[Union[list[str], Series[str], str]]
            Record ID of the project in corresponding hydrogen database if the project is blue hydrogen project
        ccus_capex_support_scheme_name: Optional[Union[list[str], Series[str], str]]
            Name of the capital expenditure (CapEx) support scheme under which the project is funded or incentivized.
        hydrogen_capex_support_scheme_name: Optional[Union[list[str], Series[str], str]]
            Name of the capital expenditure (CapEx) support scheme under which the project is funded or incentivized.
        carbon_capture_technology_supplier: Optional[Union[list[str], Series[str], str]]
            Name of the company supplying the carbon capture technologies. Represents the main technology provider.
        ccus_hub_name: Optional[Union[list[str], Series[str], str]]
            Name of the CCUS hub if the project's involved.
        ccus_project_application: Optional[Union[list[str], Series[str], str]]
            Indicates the general category of the industrial sectors that the project's associated with.
        ccus_project_capture_lead: Optional[Union[list[str], Series[str], str]]
            Name of the primary company that leads the CO2 capture component of the project
        ccus_project_capture_technology: Optional[Union[list[str], Series[str], str]]
            Indicates the category of the CO2 capture technology associated with the project.
        ccus_project_capture_technology_detail: Optional[Union[list[str], Series[str], str]]
            Indicates the detailed information about the CO2 capture technology associated with the project.
        ccus_project_carbon_use: Optional[Union[list[str], Series[str], str]]
            Indicates the type of the CO2 destinations that the captured CO2 is used/stored.
        ccus_project_carbon_use_details: Optional[Union[list[str], Series[str], str]]
            Indicates detailed information about the CO2 destinations that the captured CO2 is used/stored.
        ccus_project_offtaker_eor: Optional[Union[list[str], Series[str], str]]
            Name of the company that will purchase or utilize the CO2 captured in the CCUS project through Enhanced Oil Recovery (EOR) methods.
        ccus_project_scale: Optional[Union[list[str], Series[str], str]]
            Indicates the scale of the project categorized into 3 general buckets: pilot projects refer to the projects with the capacity smaller than 100,000 metric tons of CO2 annually; Small projects refer to the projects larger than 100,000 but no more than 400,000 metric tons of CO2 annually; Large projects are commercial projects with capacity more than 400,000 metric ton of CO2 annually.
        ccus_project_scope: Optional[Union[list[str], Series[str], str]]
            Indicates the scope of the project operational or under development to include various components of the value chain. Hub related capture projects are listed as capture and the infrastructure of the CCUS hubs are marked as transport and storage respectively.
        ccus_project_source: Optional[Union[list[str], Series[str], str]]
            Indicates the source of the emission that the project is or intended to capture from.
        ccus_project_storage_lead: Optional[Union[list[str], Series[str], str]]
            Name of the primary company that leads the CO2 storage component of the project
        ccus_project_storage_site_details: Optional[Union[list[str], Series[str], str]]
            Additional information of the storage site
        ccus_project_technology_solution: Optional[Union[list[str], Series[str], str]]
            Indicates the type of the CCUS capture system ranging from CCS, CCU to DAC (direct air capture).
        ccus_project_transport_lead: Optional[Union[list[str], Series[str], str]]
            Name of the primary company that leads the CO2 transport component of the project
        ccus_project_utilization_or_storage: Optional[Union[list[str], Series[str], str]]
            Indicates the categories of the sites for CO2 destinations, whether it's utilization and storage.
        city_county: Optional[Union[list[str], Series[str], str]]
            Name of the city, municipality, or county where the entity (e.g., factory, plant, project site) is located.
        c_o2_capture_technology: Optional[Union[list[str], Series[str], str]]
            Indicates type of the capture system design that's involved in the project ranging from pre-combustion, post-combustion, oxy-combustion to inherent capture.
        c_o2_capture_uom: Optional[Union[list[str], Series[str], str]]
            Unit of measurement for the CO2 capture capacity
        c_o2_end_use_detail: Optional[Union[list[str], Series[str], str]]
            Indicates the application sector where byproduct CO2 will be be consumed
        created_time: Optional[date]
            Timestamp indicating when the factory record was first created in the system. Important for version tracking, internal audits, and source accountability.
        created_time_lt: Optional[date]
            Filter records where created time is less than the supplied date.
        created_time_lte: Optional[date]
            Filter records where created time is less than or equal to the supplied date.
        created_time_gt: Optional[date]
            Filter records where created time is greater than the supplied date.
        created_time_gte: Optional[date]
            Filter records where created time is greater than or equal to the supplied date.
        date_announced: Optional[date]
            Full date when the entity (e.g., factory, asset, equipment supply contract, or project) was publicly announced or disclosed by a stakeholder. (DD/MM/YYYY)
        date_announced_lt: Optional[date]
            Filter records where date announced is less than the supplied date.
        date_announced_lte: Optional[date]
            Filter records where date announced is less than or equal to the supplied date.
        date_announced_gt: Optional[date]
            Filter records where date announced is greater than the supplied date.
        date_announced_gte: Optional[date]
            Filter records where date announced is greater than or equal to the supplied date.
        date_completed: Optional[date]
            Full date when major construction activities for the project were completed. May precede grid interconnection or commissioning. (MM/DD/YYYY)
        date_completed_lt: Optional[date]
            Filter records where date completed is less than the supplied date.
        date_completed_lte: Optional[date]
            Filter records where date completed is less than or equal to the supplied date.
        date_completed_gt: Optional[date]
            Filter records where date completed is greater than the supplied date.
        date_completed_gte: Optional[date]
            Filter records where date completed is greater than or equal to the supplied date.
        date_construction: Optional[date]
            Full date when construction or physical build-out of the entity (e.g., factory, asset, project) commenced. Typically marks the start of civil works or infrastructure installation. (DD/MM/YYYY)
        date_construction_lt: Optional[date]
            Filter records where date construction is less than the supplied date.
        date_construction_lte: Optional[date]
            Filter records where date construction is less than or equal to the supplied date.
        date_construction_gt: Optional[date]
            Filter records where date construction is greater than the supplied date.
        date_construction_gte: Optional[date]
            Filter records where date construction is greater than or equal to the supplied date.
        date_construction_estimated: Optional[date]
            Full date when construction or physical build-out of the entity (e.g., factory, asset, project) was originally targeted by the project developers (DD/MM/YYYY)
        date_construction_estimated_lt: Optional[date]
            Filter records where date construction estimated is less than the supplied date.
        date_construction_estimated_lte: Optional[date]
            Filter records where date construction estimated is less than or equal to the supplied date.
        date_construction_estimated_gt: Optional[date]
            Filter records where date construction estimated is greater than the supplied date.
        date_construction_estimated_gte: Optional[date]
            Filter records where date construction estimated is greater than or equal to the supplied date.
        date_financed: Optional[date]
            Full date when the project achieved financial close or secured binding financing commitments. Used to mark the start of execution phase. (MM/DD/YYYY)
        date_financed_lt: Optional[date]
            Filter records where date financed is less than the supplied date.
        date_financed_lte: Optional[date]
            Filter records where date financed is less than or equal to the supplied date.
        date_financed_gt: Optional[date]
            Filter records where date financed is greater than the supplied date.
        date_financed_gte: Optional[date]
            Filter records where date financed is greater than or equal to the supplied date.
        date_offline: Optional[date]
            Full date when the entity (e.g., factory, asset, project) ceased operations, was decommissioned, or formally retired. (DD/MM/YYYY)
        date_offline_lt: Optional[date]
            Filter records where date offline is less than the supplied date.
        date_offline_lte: Optional[date]
            Filter records where date offline is less than or equal to the supplied date.
        date_offline_gt: Optional[date]
            Filter records where date offline is greater than the supplied date.
        date_offline_gte: Optional[date]
            Filter records where date offline is greater than or equal to the supplied date.
        date_online: Optional[date]
            Full date when the project was commissioned and began generating power or delivering product or equipment. Used to confirm the start date for commercial operations.
        date_online_lt: Optional[date]
            Filter records where date online is less than the supplied date.
        date_online_lte: Optional[date]
            Filter records where date online is less than or equal to the supplied date.
        date_online_gt: Optional[date]
            Filter records where date online is greater than the supplied date.
        date_online_gte: Optional[date]
            Filter records where date online is greater than or equal to the supplied date.
        date_permitting_completion: Optional[date]
            Full date when the project completed all required permitting or regulatory approvals. Indicates regulatory readiness to proceed to financing or construction. (MM/DD/YYYY)
        date_permitting_completion_lt: Optional[date]
            Filter records where date permitting completion is less than the supplied date.
        date_permitting_completion_lte: Optional[date]
            Filter records where date permitting completion is less than or equal to the supplied date.
        date_permitting_completion_gt: Optional[date]
            Filter records where date permitting completion is greater than the supplied date.
        date_permitting_completion_gte: Optional[date]
            Filter records where date permitting completion is greater than or equal to the supplied date.
        developer: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies responsible for developing the entity (e.g., project, factory, or asset). This field captures the entity that led or coordinated the development process.
        e_pc_contractor_ammonia: Optional[Union[list[str], Series[str], str]]
            Name of the Engineering, Procurement, and Construction (EPC) contractor responsible for executing the ammonia part of the project. This entity oversees turnkey delivery of the infrastructure.
        ccus_epc_contractor: Optional[Union[list[str], Series[str], str]]
            Name of the Engineering, Procurement, and Construction (EPC) contractor responsible for executing the project. This entity oversees turnkey delivery of the infrastructure.
        e_pc_contractor_hydrogen: Optional[Union[list[str], Series[str], str]]
            Name of the Engineering, Procurement, and Construction (EPC) contractor responsible for executing the hydrogen project. This entity oversees turnkey delivery of the infrastructure.
        ccus_feed_contractor: Optional[Union[list[str], Series[str], str]]
            Name of the company or financial institution conducting the front-end engineering and design for the entity (e.g., factory, port, or project).
        hydrogen_feed_contractor: Optional[Union[list[str], Series[str], str]]
            Name of the company or financial institution conducting the front-end engineering and design for the entity (e.g., factory, port, or project).
        ccus_financing_currency: Optional[Union[list[str], Series[str], str]]
            Reference to the official currency associated with the total investment value.
        hydrogen_financing_currency: Optional[Union[list[str], Series[str], str]]
            Reference to the official currency associated with the total investment value.
        ccus_financing_provider: Optional[Union[list[str], Series[str], str]]
            Name of the company or financial institution providing financing for the entity (e.g., factory, port, or project). Represents a source of repayable capital such as loans, credit facilities, or structured finance instruments.
        hydrogen_financing_provider: Optional[Union[list[str], Series[str], str]]
            Name of the company or financial institution providing financing for the entity (e.g., factory, port, or project). Represents a source of repayable capital such as loans, credit facilities, or structured finance instruments.
        ccus_financing_value: Optional[Union[list[str], Series[str], str]]
            Total financing value associated with the entity, expressed in the designated financing currency. Represents debt-based or repayable capital secured for construction, development, or procurement activities.
        hydrogen_financing_value: Optional[Union[list[str], Series[str], str]]
            Total financing value associated with the entity, expressed in the designated financing currency. Represents debt-based or repayable capital secured for construction, development, or procurement activities.
        ccus_funding_currency: Optional[Union[list[str], Series[str], str]]
            Reference to the official currency associated with the total funding value.
        hydrogen_funding_currency: Optional[Union[list[str], Series[str], str]]
            Reference to the official currency associated with the total funding value.
        ccus_funding_provider: Optional[Union[list[str], Series[str], str]]
            Name of the organization or agency providing funding for the entity (e.g., factory, port, or project). Represents a source of non-repayable capital such as grants, subsidies, or public incentive programs.
        hydrogen_funding_provider: Optional[Union[list[str], Series[str], str]]
            Name of the organization or agency providing funding for the entity (e.g., factory, port, or project). Represents a source of non-repayable capital such as grants, subsidies, or public incentive programs.
        ccus_funding_value: Optional[Union[list[str], Series[str], str]]
            Total funding value associated with the entity, expressed in the designated funding currency. Represents non-repayable capital received through grants, subsidies, or public programs that do not require financial return.
        hydrogen_funding_value: Optional[Union[list[str], Series[str], str]]
            Total funding value associated with the entity, expressed in the designated funding currency. Represents non-repayable capital received through grants, subsidies, or public programs that do not require financial return.
        ccus_has_capex_support: Optional[Union[list[str], Series[str], str]]
            Binary flag (Yes/No) indicating whether the project receives any capital expenditure (CAPEX) support
        hydrogen_has_capex_support: Optional[Union[list[str], Series[str], str]]
            Binary flag (Yes/No) indicating whether the project receives any capital expenditure (CAPEX) support
        hydrogen_export_destination_geography: Optional[Union[list[str], Series[str], str]]
            Country that the project is targeting for exports once it has fully commissioned
        hydrogen_output_product: Optional[Union[list[str], Series[str], str]]
            Specifies the primary product generated by the hydrogen project or facility. Includes hydrogen and hydrogen-derived carriers such as ammonia, methanol, or other conversion products.
        hydrogen_output_product_detail: Optional[Union[list[str], Series[str], str]]
            Text string to specify details of the output product of the hydrogen production facility. E.g., fertiliser, specific chemicals, type of liquid fuel
        hydrogen_primary_end_use_sector: Optional[Union[list[str], Series[str], str]]
            Indicates the primary application sector targeted by the project.
        hydrogen_primary_end_use_sector_detail: Optional[Union[list[str], Series[str], str]]
            Indicates the details of the primary application sector targeted by the project.
        hydrogen_project_ammonia_capacity_uom_ton_per_year: Optional[Union[list[str], Series[str], str]]
            Planned annual ammonia capacity of the project in metric tonnes per year
        hydrogen_project_ammonia_production_uom_ton_per_year: Optional[Union[list[str], Series[str], str]]
            Planned annual ammonia production of the project in metric tonnes per year. Derived from H2ProjectAmmoniaCapacity multiplied by H2ProjectFeestockEnergyCapacityFactorMin
        hydrogen_project_ammonia_storage_capacity_ton: Optional[Union[list[str], Series[str], str]]
            Planned onsite ammonia storage capacity at the project. Specified value represents maximum available capacity in metric tonnes per year
        hydrogen_project_carbon_intensity_kg_co2_per_kg_hydrogen: Optional[Union[list[str], Series[str], str]]
            Announced or certified carbon intensity of the hydrogen or derivative produced at the project. The value is specified in kilogram of carbon dioxide per kilogram of hydrogen produced
        hydrogen_project_co2_capture_uom_ton_per_year: Optional[Union[list[str], Series[str], str]]
            Volume of carbon dioxide captured onsite at the project. Field calculated from H2ProjectCaptureIntensityKgCO2PerKgH2 and H2ProjectOutputCapacityPerYear
        hydrogen_project_derivative_export_capacity_uom_ton_per_year: Optional[Union[list[str], Series[str], str]]
            Announced capacity of hydrogen derivative that will be produced by the project. Specified in metric tonnes per year
        hydrogen_project_export_capacity_uom_ton_per_year: Optional[Union[list[str], Series[str], str]]
            Calculation of export capacity of the project. Returns H2ProjectExportCapacityTPYReported if there is a value. If not, the value returned is calculated from H2ProjectDerivativeExportCapacityTPY and H2ProjectKgDerivativePerKgHydrogen
        hydrogen_project_export_product: Optional[Union[list[str], Series[str], str]]
            Specifies the product intended for export from the hydrogen project. Includes hydrogen or hydrogen-derived products such as ammonia, methanol, or other converted forms designated for international delivery.
        hydrogen_project_feedstock_energy: Optional[Union[list[str], Series[str], str]]
            Specifies the type of primary energy used to produce hydrogen at the project. Includes renewable, fossil-based, and mixed electricity sources depending on the hydrogen production pathway.
        hydrogen_project_gas_consumption_uom_ton_per_year: Optional[Union[list[str], Series[str], str]]
            Natural gas consumption for projects based on steam-methane reforming or methane pyrolysis
        hydrogen_project_heat_source_detail: Optional[Union[list[str], Series[str], str]]
            Details of heat source for hydrogen project
        hydrogen_project_hydrogen_production_per_year: Optional[Union[list[str], Series[str], str]]
            Calculation of hydrogen production per year in metric tonnes. Is derived from H2ProjectHydrogenProductionPerYear and H2ProjectFeestockEnergyCapacityFactorMin
        hydrogen_project_hydrogen_production_technololgy: Optional[Union[list[str], Series[str], str]]
            Specifies the hydrogen production technology used at the project. Includes electrolysis-based, fossil-based, and other known or unknown production pathways, with or without carbon capture.
        hydrogen_project_liquifier_capacity_ton_per_year: Optional[Union[list[str], Series[str], str]]
            Total installed or planned capacity in metric tonnes per year for how much hydrogen the project can liquefy
        hydrogen_project_methanol_capacity_ton_per_year: Optional[Union[list[str], Series[str], str]]
            Total installed or planned capacity in metric tonnes per year for how methanol the project can produce or is planning to produce. Returns the value from H2ProjectMethanolCapacityTPYReported if this is present, or calculates from H2ProjectOutputCapacityPerYear
        hydrogen_project_methanol_production_ton_per_year: Optional[Union[list[str], Series[str], str]]
            Production in metric tonnes per of methanol. Calculated from H2ProjectMethanolCapacityTPY and H2ProjectFeestockEnergyCapacityFactorMin
        hydrogen_project_onsite_storage_capacity_ton: Optional[Union[list[str], Series[str], str]]
            Total installed or planned capacity of on-site hydrogen storage at the project
        hydrogen_project_output_capacity_per_year: Optional[Union[list[str], Series[str], str]]
            Installed or planned output capacity in tonnes per year hydrogen. Returns H2ProjectOutputCapacityPerYearReported if there is a value or calculates from H2ProjectElectrolyzerCapacityReported or H2ProjectOutputCapacityNM3PerHourReported
        hydrogen_project_production_support_provider_detail: Optional[Union[list[str], Series[str], str]]
            Public body or institution providing revenue support to the project once it has fully commissioned. Usually either a contract for difference scheme or a fixed subsidy per kilogram of production
        hydrogen_project_production_support_scheme_detail: Optional[Union[list[str], Series[str], str]]
            Name of revenue support scheme that is managed by the public body or institution specified in ProjectProductionSupportProviderDetail
        hydrogen_project_production_support_value_local_per_kg_hydrogen: Optional[Union[list[str], Series[str], str]]
            Value of revenue support scheme in local currency per kilogram of hydrogen production
        hydrogen_project_will_export: Optional[Union[list[str], Series[str], str]]
            Binary (yes/no) flag for whether the project will export hydrogen or derivative output
        hydrogen_secondary_end_use_sector: Optional[Union[list[str], Series[str], str]]
            Indicates the secondary application sectors targeted by the project
        hydrogen_secondary_end_use_sector_detail: Optional[Union[list[str], Series[str], str]]
            Indicates the details of the secondary application sectors targeted by the project
        hydrogen_technology: Optional[Union[list[str], Series[str], str]]
            Lookup field linked to H2ProjectHydrogenProductionTechnology
        ccus_investment_currency: Optional[Union[list[str], Series[str], str]]
            Reference to the official currency associated with the total investment value.
        hydrogen_investment_currency: Optional[Union[list[str], Series[str], str]]
            Reference to the official currency associated with the total investment value.
        ccus_investment_value: Optional[Union[list[str], Series[str], str]]
            Total investment value associated with the entity, expressed in the designated investment currency. Represents capital expenditure for establishment, procurement, or expansion activities.
        hydrogen_investment_value: Optional[Union[list[str], Series[str], str]]
            Total investment value associated with the entity, expressed in the designated investment currency. Represents capital expenditure for establishment, procurement, or expansion activities.
        hydrogen_investment_value_local_reported: Optional[Union[list[str], Series[str], str]]
            Total reported investment value associated with the entity, expressed in the designated investment currency. Represents capital expenditure for establishment, procurement, or expansion activities.
        is_blue_hydrogen_project: Optional[Union[list[str], Series[str], str]]
            Binary (yes/no) selection that designates whether the project involves the production of blue hydrogen.
        is_ccus_hub: Optional[Union[list[str], Series[str], str]]
            Yes/No flag indicating whether the CCUS project is associated with a hub development
        is_ccus_project_eor_present: Optional[Union[list[str], Series[str], str]]
            Binary (Yes/No) questions to indicate that whether the project is or intended to dispose CO2 in enhanced oil recovery (EOR) practice.
        is_hybrid_project: Optional[Union[list[str], Series[str], str]]
            Binary flag (Yes/No) indicating whether the project integrates multiple technologies (e.g., wind-solar hybrid, wind-storage hybrid). Used to identify hybridization in project architecture.
        is_tendered_project: Optional[Union[list[str], Series[str], str]]
            Indicator of whether the project has gone through a formal tendering process.
        i_sorto_region: Optional[Union[list[str], Series[str], str]]
            Indicates the Independent System Operator (ISO) or Regional Transmission Organization (RTO) jurisdiction the project falls under. Primarily used for U.S.-based projects to classify grid connectivity zones such as PJM, ERCOT, MISO, CAISO, etc. Enables transmission-level segmentation and regulatory analysis.
        latitude: Optional[Union[list[str], Series[str], str]]
            Latitude coordinate of the asset location, stored in decimal format.
        ccus_legacy_owner: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies previously designated as owner(s) of the entity (e.g., factory, port, or project). Used to capture historical ownership information no longer active in the current period.
        longitude: Optional[Union[list[str], Series[str], str]]
            Longitude coordinate of the factory location, stored in decimal format.
        modified_time: Optional[date]
            Timestamp of the most recent update made to the factory record. Ensures traceability of changes.
        modified_time_lt: Optional[date]
            Filter records where modified time is less than the supplied date.
        modified_time_lte: Optional[date]
            Filter records where modified time is less than or equal to the supplied date.
        modified_time_gt: Optional[date]
            Filter records where modified time is greater than the supplied date.
        modified_time_gte: Optional[date]
            Filter records where modified time is greater than or equal to the supplied date.
        ccus_oand_m_contract_end_date: Optional[date]
            Full date when the operations and maintenance (O&M) contract is scheduled to end. Calculated by adding the duration in years to the contract start date. (MM/DD/YYYY)
        ccus_oand_m_contract_end_date_lt: Optional[date]
            Filter records where ccus oand m contract end date is less than the supplied date.
        ccus_oand_m_contract_end_date_lte: Optional[date]
            Filter records where ccus oand m contract end date is less than or equal to the supplied date.
        ccus_oand_m_contract_end_date_gt: Optional[date]
            Filter records where ccus oand m contract end date is greater than the supplied date.
        ccus_oand_m_contract_end_date_gte: Optional[date]
            Filter records where ccus oand m contract end date is greater than or equal to the supplied date.
        hydrogen_oand_m_contract_end_date: Optional[date]
            Full date when the operations and maintenance (O&M) contract is scheduled to end. Calculated by adding the duration in years to the contract start date. (MM/DD/YYYY)
        hydrogen_oand_m_contract_end_date_lt: Optional[date]
            Filter records where hydrogen oand m contract end date is less than the supplied date.
        hydrogen_oand_m_contract_end_date_lte: Optional[date]
            Filter records where hydrogen oand m contract end date is less than or equal to the supplied date.
        hydrogen_oand_m_contract_end_date_gt: Optional[date]
            Filter records where hydrogen oand m contract end date is greater than the supplied date.
        hydrogen_oand_m_contract_end_date_gte: Optional[date]
            Filter records where hydrogen oand m contract end date is greater than or equal to the supplied date.
        ccus_oand_m_contract_start_date: Optional[date]
            Full date when the operations and maintenance contract is scheduled to begin or was initiated. Used to establish the operational responsibility timeline. (MM/DD/YYYY)
        ccus_oand_m_contract_start_date_lt: Optional[date]
            Filter records where ccus oand m contract start date is less than the supplied date.
        ccus_oand_m_contract_start_date_lte: Optional[date]
            Filter records where ccus oand m contract start date is less than or equal to the supplied date.
        ccus_oand_m_contract_start_date_gt: Optional[date]
            Filter records where ccus oand m contract start date is greater than the supplied date.
        ccus_oand_m_contract_start_date_gte: Optional[date]
            Filter records where ccus oand m contract start date is greater than or equal to the supplied date.
        hydrogen_oand_m_contract_start_date: Optional[date]
            Full date when the operations and maintenance contract is scheduled to begin or was initiated. Used to establish the operational responsibility timeline. (MM/DD/YYYY)
        hydrogen_oand_m_contract_start_date_lt: Optional[date]
            Filter records where hydrogen oand m contract start date is less than the supplied date.
        hydrogen_oand_m_contract_start_date_lte: Optional[date]
            Filter records where hydrogen oand m contract start date is less than or equal to the supplied date.
        hydrogen_oand_m_contract_start_date_gt: Optional[date]
            Filter records where hydrogen oand m contract start date is greater than the supplied date.
        hydrogen_oand_m_contract_start_date_gte: Optional[date]
            Filter records where hydrogen oand m contract start date is greater than or equal to the supplied date.
        ccus_oand_m_contractor: Optional[Union[list[str], Series[str], str]]
            Name of the company responsible for operations and maintenance (O&M) of the project. This entity manages day-to-day functioning, repairs, and ongoing performance.
        hydrogen_oand_m_contractor: Optional[Union[list[str], Series[str], str]]
            Name of the company responsible for operations and maintenance (O&M) of the project. This entity manages day-to-day functioning, repairs, and ongoing performance.
        ccus_oand_m_duration_year: Optional[Union[list[str], Series[str], str]]
            Duration (in years) of the operations and maintenance (O&M) contract.
        hydrogen_oand_m_duration_year: Optional[Union[list[str], Series[str], str]]
            Duration (in years) of the operations and maintenance (O&M) contract.
        offtake_name: Optional[Union[list[str], Series[str], str]]
            Name assigned to the offtake contract. Includes distinguishing details to uniquely identify the contract
        offtaker: Optional[Union[list[str], Series[str], str]]
            Name of the company or entity purchasing electricity or clean energy products under the offtake agreement. May act as an end user, trader, aggregator, or intermediary.
        ccus_operator: Optional[Union[list[str], Series[str], str]]
            Name of the company responsible for operating the entity (e.g., factory, project, port). This entity oversees day-to-day management, execution, and operational activities.
        hydrogen_operator: Optional[Union[list[str], Series[str], str]]
            Name of the company responsible for operating the entity (e.g., factory, project, port). This entity oversees day-to-day management, execution, and operational activities.
        ccus_other_owner: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies identified as secondary owners or stakeholders in the entity (e.g., factory, port, or project). These entities do not receive any allocation of the associated capacity but may participate in development, financing, or shared control.
        hydrogen_other_owner: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies identified as secondary owners or stakeholders in the entity (e.g., factory, port, or project). These entities do not receive any allocation of the associated capacity but may participate in development, financing, or shared control.
        production_support_currency: Optional[Union[list[str], Series[str], str]]
            Lookup of PLEOProductionSupportCurrency
        ccus_primary_owner: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies designated as the primary owner of the entity (e.g., factory, port, or project). This entity is allocated a share of the associated capacity and typically plays a lead role in development, operation, or strategic control.
        hydrogen_primary_owner: Optional[Union[list[str], Series[str], str]]
            Name of the company or group of companies designated as the primary owner of the entity (e.g., factory, port, or project). This entity is allocated a share of the associated capacity and typically plays a lead role in development, operation, or strategic control.
        ccus_primary_owner_share: Optional[Union[list[str], Series[str], str]]
            Comma-separated numeric values indicating the ownership share (%) allocated to each primary owner of the entity (e.g., factory, port, or project). The order of values must match the order of primary owners listed. Field may be left blank if ownership is equally distributed or unknown.
        hydrogen_primary_owner_share: Optional[Union[list[str], Series[str], str]]
            Comma-separated numeric values indicating the ownership share (%) allocated to each primary owner of the entity (e.g., factory, port, or project). The order of values must match the order of primary owners listed. Field may be left blank if ownership is equally distributed or unknown.
        production_support_value_local_per_kg: Optional[Union[list[str], Series[str], str]]
            Specifies amount of subsidy that a project is receiving once it is fully commissioned in local currency per kilogram of hydrogen equivalent
        project_co2_capture_capacity_per_year: Optional[Union[list[str], Series[str], str]]
            Total installed or planned project capacity measured in Million metric tons of CO2 (MtCO2).
        ccus_project_name: Optional[Union[list[str], Series[str], str]]
            Official or publicly known name of the project. Used for project-level tracking and correlation with asset databases.
        ccus_project_name_full: Optional[Union[list[str], Series[str], str]]
            Extended full name of the project created by amalgamating the project name with the project phase.
        ccus_project_name_native: Optional[Union[list[str], Series[str], str]]
            Native or local-language version of the project name, if applicable. Supports regional context and enhances recognition in non-English-speaking markets.
        ccus_project_phase: Optional[Union[list[str], Series[str], str]]
            Indicates the specific stage or phase of the project’s development, such as Phase 1, Phase 2, Pilot, or Expansion. For instance it helps differentiate between multiple phases within a single wind farm or cluster.
        hydrogen_project_phase: Optional[Union[list[str], Series[str], str]]
            Indicates the specific stage or phase of the project’s development, such as Phase 1, Phase 2, Pilot, or Expansion. For instance it helps differentiate between multiple phases within a single wind farm or cluster.
        ccus_project_spv_company_name: Optional[Union[list[str], Series[str], str]]
            Name of the Special Purpose Vehicle (SPV) company established specifically for the development, ownership, or operation of the project. SPVs are commonly used for isolating project risks and facilitating financing structures.
        hydrogen_project_spv_company_name: Optional[Union[list[str], Series[str], str]]
            Name of the Special Purpose Vehicle (SPV) company established specifically for the development, ownership, or operation of the project. SPVs are commonly used for isolating project risks and facilitating financing structures.
        project_status: Optional[Union[list[str], Series[str], str]]
            Granular lifecycle status of the project based on public disclosures or internal tracking. Values reflect specific development stages such as “Announced,” “Permitted,” “Under Construction,” “Operational,” or “Decommissioned.” Serves as the base for categorization into broader lifecycle groups.
        project_status_major: Optional[Union[list[str], Series[str], str]]
            Standardized parent category that groups granular project statuses into broader lifecycle stages such as “Planned,” “Construction,” “Operating,” or “Retired.” Used for simplified filtering and high-level comparison across technologies and geographies.
        ccus_project_supply_capacity_ac: Optional[Union[list[str], Series[str], str]]
            AC capacity of the upstream facility supplying CO₂ to the CCUS project, typically a power plant.
        ccus_record_id: Optional[Union[list[str], Series[str], str]]
            A unique alphanumeric identifier assigned to each record using internal naming conventions. The format ensures consistency, deduplication, and cross-system integration. Each ID includes a team/source prefix (e.g., CET), a technology tag (e.g., ESS, WIND, PV), a concept label indicating asset type (e.g., PROJ for project, FAC for factory), and a sequential numeric code (e.g., CETPROJSMR8, CETESSFAC1194)
        region_major: Optional[Union[list[str], Series[str], str]]
            High-level macro-region associated with the Geography, used for global rollups and strategic segmentation. Examples: Asia Pacific, Europe, Middle East & Africa, Americas.
        region_minor: Optional[Union[list[str], Series[str], str]]
            Subregional grouping derived from Geography to enable structured aggregation and analysis. Examples: Southeast Asia, Central Europe, East Africa.
        geography: Optional[Union[list[str], Series[str], str]]
            Official S&P Global Ontology classification for geography and regions
        state_province: Optional[Union[list[str], Series[str], str]]
            Name of the state, province, or equivalent first-level administrative division associated with the geography.
        technologies_present: Optional[Union[list[str], Series[str], str]]
            Field listing all technologies deployed within the hybrid project (e.g., Wind, Solar, Energy Storage, Hydrogen). Enables multi-technology tracking and categorization.
        technology: Optional[Union[list[str], Series[str], str]]
            The primary energy generation, storage, transmission, or conversion technology associated with the asset or facility.
        technology_major: Optional[Union[list[str], Series[str], str]]
            The top-level category representing the hierarchical parent of the specific technology. It provides a generalized classification of the asset's function within the energy system (e.g., power generation, energy storage, hydrogen production)
        tender_name: Optional[Union[list[str], Series[str], str]]
            Name of the tender associated with the project.
        uom: Optional[Union[list[str], Series[str], str]]
            Reference to the official S&P Global Ontology unit of measure (e.g., megawatts, metric tons).
        year_announced: Optional[Union[list[str], Series[str], str]]
            Calendar year in which the entity (e.g., factory, asset, equipment supply contract, or project) was publicly announced. (YYYY)
        year_offline: Optional[Union[list[str], Series[str], str]]
            Calendar year in which the entity (e.g., factory, asset, project) ceased operations, was decommissioned, or formally retired. (YYYY)
        year_online: Optional[Union[list[str], Series[str], str]]
            Calendar year in which the entity (e.g., factory, asset, project) ceased operations, was decommissioned, or formally retired. (YYYY)
        filter_exp: Optional[str]
            Optional filter expression appended to filters generated from the other arguments.
        page: int
            Page number to retrieve.
        page_size: int
            Maximum number of records to retrieve per page.
        raw: bool
            When True, return the raw requests Response instead of a DataFrame.
        paginate: bool
            When True, retrieve all available pages.

        Returns
        -------
        DataFrame or Response
            A normalized pandas DataFrame, or the raw response when ``raw=True``."""
        filter_params: list[str] = []
        filter_params.append(
            list_to_filter("ammoniaEndUseDetail", ammonia_end_use_detail)
        )
        filter_params.append(list_to_filter("ammoniaLegacyOwner", ammonia_legacy_owner))
        filter_params.append(list_to_filter("ammoniaOperator", ammonia_operator))
        filter_params.append(list_to_filter("ammoniaOtherOwner", ammonia_other_owner))
        filter_params.append(
            list_to_filter(
                "ammoniaPlantEquipmentSupplier", ammonia_plant_equipment_supplier
            )
        )
        filter_params.append(
            list_to_filter("ammoniaPrimaryOwner", ammonia_primary_owner)
        )
        filter_params.append(list_to_filter("hydrogenRecordID", hydrogen_record_id))
        filter_params.append(
            list_to_filter("ccusCapexSupportSchemeName", ccus_capex_support_scheme_name)
        )
        filter_params.append(
            list_to_filter(
                "hydrogenCapexSupportSchemeName", hydrogen_capex_support_scheme_name
            )
        )
        filter_params.append(
            list_to_filter(
                "carbonCaptureTechnologySupplier", carbon_capture_technology_supplier
            )
        )
        filter_params.append(list_to_filter("ccusHubName", ccus_hub_name))
        filter_params.append(
            list_to_filter("ccusProjectApplication", ccus_project_application)
        )
        filter_params.append(
            list_to_filter("ccusProjectCaptureLead", ccus_project_capture_lead)
        )
        filter_params.append(
            list_to_filter(
                "ccusProjectCaptureTechnology", ccus_project_capture_technology
            )
        )
        filter_params.append(
            list_to_filter(
                "ccusProjectCaptureTechnologyDetail",
                ccus_project_capture_technology_detail,
            )
        )
        filter_params.append(
            list_to_filter("ccusProjectCarbonUse", ccus_project_carbon_use)
        )
        filter_params.append(
            list_to_filter(
                "ccusProjectCarbonUseDetails", ccus_project_carbon_use_details
            )
        )
        filter_params.append(
            list_to_filter("ccusProjectOfftakerEOR", ccus_project_offtaker_eor)
        )
        filter_params.append(list_to_filter("ccusProjectScale", ccus_project_scale))
        filter_params.append(list_to_filter("ccusProjectScope", ccus_project_scope))
        filter_params.append(list_to_filter("ccusProjectSource", ccus_project_source))
        filter_params.append(
            list_to_filter("ccusProjectStorageLead", ccus_project_storage_lead)
        )
        filter_params.append(
            list_to_filter(
                "ccusProjectStorageSiteDetails", ccus_project_storage_site_details
            )
        )
        filter_params.append(
            list_to_filter(
                "ccusProjectTechnologySolution", ccus_project_technology_solution
            )
        )
        filter_params.append(
            list_to_filter("ccusProjectTransportLead", ccus_project_transport_lead)
        )
        filter_params.append(
            list_to_filter(
                "ccusProjectUtilizationOrStorage", ccus_project_utilization_or_storage
            )
        )
        filter_params.append(list_to_filter("cityCounty", city_county))
        filter_params.append(
            list_to_filter("cO2CaptureTechnology", c_o2_capture_technology)
        )
        filter_params.append(list_to_filter("cO2CaptureUom", c_o2_capture_uom))
        filter_params.append(list_to_filter("cO2EndUseDetail", c_o2_end_use_detail))
        filter_params.append(list_to_filter("createdTime", created_time))
        if created_time_lt is not None:
            filter_params.append(f'createdTime < "{created_time_lt}"')
        if created_time_lte is not None:
            filter_params.append(f'createdTime <= "{created_time_lte}"')
        if created_time_gt is not None:
            filter_params.append(f'createdTime > "{created_time_gt}"')
        if created_time_gte is not None:
            filter_params.append(f'createdTime >= "{created_time_gte}"')
        filter_params.append(list_to_filter("dateAnnounced", date_announced))
        if date_announced_lt is not None:
            filter_params.append(f'dateAnnounced < "{date_announced_lt}"')
        if date_announced_lte is not None:
            filter_params.append(f'dateAnnounced <= "{date_announced_lte}"')
        if date_announced_gt is not None:
            filter_params.append(f'dateAnnounced > "{date_announced_gt}"')
        if date_announced_gte is not None:
            filter_params.append(f'dateAnnounced >= "{date_announced_gte}"')
        filter_params.append(list_to_filter("dateCompleted", date_completed))
        if date_completed_lt is not None:
            filter_params.append(f'dateCompleted < "{date_completed_lt}"')
        if date_completed_lte is not None:
            filter_params.append(f'dateCompleted <= "{date_completed_lte}"')
        if date_completed_gt is not None:
            filter_params.append(f'dateCompleted > "{date_completed_gt}"')
        if date_completed_gte is not None:
            filter_params.append(f'dateCompleted >= "{date_completed_gte}"')
        filter_params.append(list_to_filter("dateConstruction", date_construction))
        if date_construction_lt is not None:
            filter_params.append(f'dateConstruction < "{date_construction_lt}"')
        if date_construction_lte is not None:
            filter_params.append(f'dateConstruction <= "{date_construction_lte}"')
        if date_construction_gt is not None:
            filter_params.append(f'dateConstruction > "{date_construction_gt}"')
        if date_construction_gte is not None:
            filter_params.append(f'dateConstruction >= "{date_construction_gte}"')
        filter_params.append(
            list_to_filter("dateConstructionEstimated", date_construction_estimated)
        )
        if date_construction_estimated_lt is not None:
            filter_params.append(
                f'dateConstructionEstimated < "{date_construction_estimated_lt}"'
            )
        if date_construction_estimated_lte is not None:
            filter_params.append(
                f'dateConstructionEstimated <= "{date_construction_estimated_lte}"'
            )
        if date_construction_estimated_gt is not None:
            filter_params.append(
                f'dateConstructionEstimated > "{date_construction_estimated_gt}"'
            )
        if date_construction_estimated_gte is not None:
            filter_params.append(
                f'dateConstructionEstimated >= "{date_construction_estimated_gte}"'
            )
        filter_params.append(list_to_filter("dateFinanced", date_financed))
        if date_financed_lt is not None:
            filter_params.append(f'dateFinanced < "{date_financed_lt}"')
        if date_financed_lte is not None:
            filter_params.append(f'dateFinanced <= "{date_financed_lte}"')
        if date_financed_gt is not None:
            filter_params.append(f'dateFinanced > "{date_financed_gt}"')
        if date_financed_gte is not None:
            filter_params.append(f'dateFinanced >= "{date_financed_gte}"')
        filter_params.append(list_to_filter("dateOffline", date_offline))
        if date_offline_lt is not None:
            filter_params.append(f'dateOffline < "{date_offline_lt}"')
        if date_offline_lte is not None:
            filter_params.append(f'dateOffline <= "{date_offline_lte}"')
        if date_offline_gt is not None:
            filter_params.append(f'dateOffline > "{date_offline_gt}"')
        if date_offline_gte is not None:
            filter_params.append(f'dateOffline >= "{date_offline_gte}"')
        filter_params.append(list_to_filter("dateOnline", date_online))
        if date_online_lt is not None:
            filter_params.append(f'dateOnline < "{date_online_lt}"')
        if date_online_lte is not None:
            filter_params.append(f'dateOnline <= "{date_online_lte}"')
        if date_online_gt is not None:
            filter_params.append(f'dateOnline > "{date_online_gt}"')
        if date_online_gte is not None:
            filter_params.append(f'dateOnline >= "{date_online_gte}"')
        filter_params.append(
            list_to_filter("datePermittingCompletion", date_permitting_completion)
        )
        if date_permitting_completion_lt is not None:
            filter_params.append(
                f'datePermittingCompletion < "{date_permitting_completion_lt}"'
            )
        if date_permitting_completion_lte is not None:
            filter_params.append(
                f'datePermittingCompletion <= "{date_permitting_completion_lte}"'
            )
        if date_permitting_completion_gt is not None:
            filter_params.append(
                f'datePermittingCompletion > "{date_permitting_completion_gt}"'
            )
        if date_permitting_completion_gte is not None:
            filter_params.append(
                f'datePermittingCompletion >= "{date_permitting_completion_gte}"'
            )
        filter_params.append(list_to_filter("developer", developer))
        filter_params.append(
            list_to_filter("ePCContractorAmmonia", e_pc_contractor_ammonia)
        )
        filter_params.append(list_to_filter("ccusEPCContractor", ccus_epc_contractor))
        filter_params.append(
            list_to_filter("ePCContractorHydrogen", e_pc_contractor_hydrogen)
        )
        filter_params.append(list_to_filter("ccusFeedContractor", ccus_feed_contractor))
        filter_params.append(
            list_to_filter("hydrogenFeedContractor", hydrogen_feed_contractor)
        )
        filter_params.append(
            list_to_filter("ccusFinancingCurrency", ccus_financing_currency)
        )
        filter_params.append(
            list_to_filter("hydrogenFinancingCurrency", hydrogen_financing_currency)
        )
        filter_params.append(
            list_to_filter("ccusFinancingProvider", ccus_financing_provider)
        )
        filter_params.append(
            list_to_filter("hydrogenFinancingProvider", hydrogen_financing_provider)
        )
        filter_params.append(list_to_filter("ccusFinancingValue", ccus_financing_value))
        filter_params.append(
            list_to_filter("hydrogenFinancingValue", hydrogen_financing_value)
        )
        filter_params.append(
            list_to_filter("ccusFundingCurrency", ccus_funding_currency)
        )
        filter_params.append(
            list_to_filter("hydrogenFundingCurrency", hydrogen_funding_currency)
        )
        filter_params.append(
            list_to_filter("ccusFundingProvider", ccus_funding_provider)
        )
        filter_params.append(
            list_to_filter("hydrogenFundingProvider", hydrogen_funding_provider)
        )
        filter_params.append(list_to_filter("ccusFundingValue", ccus_funding_value))
        filter_params.append(
            list_to_filter("hydrogenFundingValue", hydrogen_funding_value)
        )
        filter_params.append(
            list_to_filter("ccusHasCapexSupport", ccus_has_capex_support)
        )
        filter_params.append(
            list_to_filter("hydrogenHasCapexSupport", hydrogen_has_capex_support)
        )
        filter_params.append(
            list_to_filter(
                "hydrogenExportDestinationGeography",
                hydrogen_export_destination_geography,
            )
        )
        filter_params.append(
            list_to_filter("hydrogenOutputProduct", hydrogen_output_product)
        )
        filter_params.append(
            list_to_filter(
                "hydrogenOutputProductDetail", hydrogen_output_product_detail
            )
        )
        filter_params.append(
            list_to_filter(
                "hydrogenPrimaryEndUseSector", hydrogen_primary_end_use_sector
            )
        )
        filter_params.append(
            list_to_filter(
                "hydrogenPrimaryEndUseSectorDetail",
                hydrogen_primary_end_use_sector_detail,
            )
        )
        filter_params.append(
            list_to_filter(
                "hydrogenProjectAmmoniaCapacityUomTonPerYear",
                hydrogen_project_ammonia_capacity_uom_ton_per_year,
            )
        )
        filter_params.append(
            list_to_filter(
                "hydrogenProjectAmmoniaProductionUomTonPerYear",
                hydrogen_project_ammonia_production_uom_ton_per_year,
            )
        )
        filter_params.append(
            list_to_filter(
                "hydrogenProjectAmmoniaStorageCapacityTon",
                hydrogen_project_ammonia_storage_capacity_ton,
            )
        )
        filter_params.append(
            list_to_filter(
                "hydrogenProjectCarbonIntensityKgCo2PerKgHydrogen",
                hydrogen_project_carbon_intensity_kg_co2_per_kg_hydrogen,
            )
        )
        filter_params.append(
            list_to_filter(
                "hydrogenProjectCo2CaptureUomTonPerYear",
                hydrogen_project_co2_capture_uom_ton_per_year,
            )
        )
        filter_params.append(
            list_to_filter(
                "hydrogenProjectDerivativeExportCapacityUomTonPerYear",
                hydrogen_project_derivative_export_capacity_uom_ton_per_year,
            )
        )
        filter_params.append(
            list_to_filter(
                "hydrogenProjectExportCapacityUomTonPerYear",
                hydrogen_project_export_capacity_uom_ton_per_year,
            )
        )
        filter_params.append(
            list_to_filter(
                "hydrogenProjectExportProduct", hydrogen_project_export_product
            )
        )
        filter_params.append(
            list_to_filter(
                "hydrogenProjectFeedstockEnergy", hydrogen_project_feedstock_energy
            )
        )
        filter_params.append(
            list_to_filter(
                "hydrogenProjectGasConsumptionUomTonPerYear",
                hydrogen_project_gas_consumption_uom_ton_per_year,
            )
        )
        filter_params.append(
            list_to_filter(
                "hydrogenProjectHeatSourceDetail", hydrogen_project_heat_source_detail
            )
        )
        filter_params.append(
            list_to_filter(
                "hydrogenProjectHydrogenProductionPerYear",
                hydrogen_project_hydrogen_production_per_year,
            )
        )
        filter_params.append(
            list_to_filter(
                "hydrogenProjectHydrogenProductionTechnololgy",
                hydrogen_project_hydrogen_production_technololgy,
            )
        )
        filter_params.append(
            list_to_filter(
                "hydrogenProjectLiquifierCapacityTonPerYear",
                hydrogen_project_liquifier_capacity_ton_per_year,
            )
        )
        filter_params.append(
            list_to_filter(
                "hydrogenProjectMethanolCapacityTonPerYear",
                hydrogen_project_methanol_capacity_ton_per_year,
            )
        )
        filter_params.append(
            list_to_filter(
                "hydrogenProjectMethanolProductionTonPerYear",
                hydrogen_project_methanol_production_ton_per_year,
            )
        )
        filter_params.append(
            list_to_filter(
                "hydrogenProjectOnsiteStorageCapacityTon",
                hydrogen_project_onsite_storage_capacity_ton,
            )
        )
        filter_params.append(
            list_to_filter(
                "hydrogenProjectOutputCapacityPerYear",
                hydrogen_project_output_capacity_per_year,
            )
        )
        filter_params.append(
            list_to_filter(
                "hydrogenProjectProductionSupportProviderDetail",
                hydrogen_project_production_support_provider_detail,
            )
        )
        filter_params.append(
            list_to_filter(
                "hydrogenProjectProductionSupportSchemeDetail",
                hydrogen_project_production_support_scheme_detail,
            )
        )
        filter_params.append(
            list_to_filter(
                "hydrogenProjectProductionSupportValueLocalPerKgHydrogen",
                hydrogen_project_production_support_value_local_per_kg_hydrogen,
            )
        )
        filter_params.append(
            list_to_filter("hydrogenProjectWillExport", hydrogen_project_will_export)
        )
        filter_params.append(
            list_to_filter(
                "hydrogenSecondaryEndUseSector", hydrogen_secondary_end_use_sector
            )
        )
        filter_params.append(
            list_to_filter(
                "hydrogenSecondaryEndUseSectorDetail",
                hydrogen_secondary_end_use_sector_detail,
            )
        )
        filter_params.append(list_to_filter("hydrogenTechnology", hydrogen_technology))
        filter_params.append(
            list_to_filter("ccusInvestmentCurrency", ccus_investment_currency)
        )
        filter_params.append(
            list_to_filter("hydrogenInvestmentCurrency", hydrogen_investment_currency)
        )
        filter_params.append(
            list_to_filter("ccusInvestmentValue", ccus_investment_value)
        )
        filter_params.append(
            list_to_filter("hydrogenInvestmentValue", hydrogen_investment_value)
        )
        filter_params.append(
            list_to_filter(
                "hydrogenInvestmentValueLocalReported",
                hydrogen_investment_value_local_reported,
            )
        )
        filter_params.append(
            list_to_filter("isBlueHydrogenProject", is_blue_hydrogen_project)
        )
        filter_params.append(list_to_filter("isCcusHub", is_ccus_hub))
        filter_params.append(
            list_to_filter("isCcusProjectEORPresent", is_ccus_project_eor_present)
        )
        filter_params.append(list_to_filter("isHybridProject", is_hybrid_project))
        filter_params.append(list_to_filter("isTenderedProject", is_tendered_project))
        filter_params.append(list_to_filter("iSORTORegion", i_sorto_region))
        filter_params.append(list_to_filter("latitude", latitude))
        filter_params.append(list_to_filter("ccusLegacyOwner", ccus_legacy_owner))
        filter_params.append(list_to_filter("longitude", longitude))
        filter_params.append(list_to_filter("modifiedTime", modified_time))
        if modified_time_lt is not None:
            filter_params.append(f'modifiedTime < "{modified_time_lt}"')
        if modified_time_lte is not None:
            filter_params.append(f'modifiedTime <= "{modified_time_lte}"')
        if modified_time_gt is not None:
            filter_params.append(f'modifiedTime > "{modified_time_gt}"')
        if modified_time_gte is not None:
            filter_params.append(f'modifiedTime >= "{modified_time_gte}"')
        filter_params.append(
            list_to_filter("ccusOandMContractEndDate", ccus_oand_m_contract_end_date)
        )
        if ccus_oand_m_contract_end_date_lt is not None:
            filter_params.append(
                f'ccusOandMContractEndDate < "{ccus_oand_m_contract_end_date_lt}"'
            )
        if ccus_oand_m_contract_end_date_lte is not None:
            filter_params.append(
                f'ccusOandMContractEndDate <= "{ccus_oand_m_contract_end_date_lte}"'
            )
        if ccus_oand_m_contract_end_date_gt is not None:
            filter_params.append(
                f'ccusOandMContractEndDate > "{ccus_oand_m_contract_end_date_gt}"'
            )
        if ccus_oand_m_contract_end_date_gte is not None:
            filter_params.append(
                f'ccusOandMContractEndDate >= "{ccus_oand_m_contract_end_date_gte}"'
            )
        filter_params.append(
            list_to_filter(
                "hydrogenOandMContractEndDate", hydrogen_oand_m_contract_end_date
            )
        )
        if hydrogen_oand_m_contract_end_date_lt is not None:
            filter_params.append(
                f'hydrogenOandMContractEndDate < "{hydrogen_oand_m_contract_end_date_lt}"'
            )
        if hydrogen_oand_m_contract_end_date_lte is not None:
            filter_params.append(
                f'hydrogenOandMContractEndDate <= "{hydrogen_oand_m_contract_end_date_lte}"'
            )
        if hydrogen_oand_m_contract_end_date_gt is not None:
            filter_params.append(
                f'hydrogenOandMContractEndDate > "{hydrogen_oand_m_contract_end_date_gt}"'
            )
        if hydrogen_oand_m_contract_end_date_gte is not None:
            filter_params.append(
                f'hydrogenOandMContractEndDate >= "{hydrogen_oand_m_contract_end_date_gte}"'
            )
        filter_params.append(
            list_to_filter(
                "ccusOandMContractStartDate", ccus_oand_m_contract_start_date
            )
        )
        if ccus_oand_m_contract_start_date_lt is not None:
            filter_params.append(
                f'ccusOandMContractStartDate < "{ccus_oand_m_contract_start_date_lt}"'
            )
        if ccus_oand_m_contract_start_date_lte is not None:
            filter_params.append(
                f'ccusOandMContractStartDate <= "{ccus_oand_m_contract_start_date_lte}"'
            )
        if ccus_oand_m_contract_start_date_gt is not None:
            filter_params.append(
                f'ccusOandMContractStartDate > "{ccus_oand_m_contract_start_date_gt}"'
            )
        if ccus_oand_m_contract_start_date_gte is not None:
            filter_params.append(
                f'ccusOandMContractStartDate >= "{ccus_oand_m_contract_start_date_gte}"'
            )
        filter_params.append(
            list_to_filter(
                "hydrogenOandMContractStartDate", hydrogen_oand_m_contract_start_date
            )
        )
        if hydrogen_oand_m_contract_start_date_lt is not None:
            filter_params.append(
                f'hydrogenOandMContractStartDate < "{hydrogen_oand_m_contract_start_date_lt}"'
            )
        if hydrogen_oand_m_contract_start_date_lte is not None:
            filter_params.append(
                f'hydrogenOandMContractStartDate <= "{hydrogen_oand_m_contract_start_date_lte}"'
            )
        if hydrogen_oand_m_contract_start_date_gt is not None:
            filter_params.append(
                f'hydrogenOandMContractStartDate > "{hydrogen_oand_m_contract_start_date_gt}"'
            )
        if hydrogen_oand_m_contract_start_date_gte is not None:
            filter_params.append(
                f'hydrogenOandMContractStartDate >= "{hydrogen_oand_m_contract_start_date_gte}"'
            )
        filter_params.append(
            list_to_filter("ccusOandMContractor", ccus_oand_m_contractor)
        )
        filter_params.append(
            list_to_filter("hydrogenOandMContractor", hydrogen_oand_m_contractor)
        )
        filter_params.append(
            list_to_filter("ccusOandMDurationYear", ccus_oand_m_duration_year)
        )
        filter_params.append(
            list_to_filter("hydrogenOandMDurationYear", hydrogen_oand_m_duration_year)
        )
        filter_params.append(list_to_filter("offtakeName", offtake_name))
        filter_params.append(list_to_filter("offtaker", offtaker))
        filter_params.append(list_to_filter("ccusOperator", ccus_operator))
        filter_params.append(list_to_filter("hydrogenOperator", hydrogen_operator))
        filter_params.append(list_to_filter("ccusOtherOwner", ccus_other_owner))
        filter_params.append(list_to_filter("hydrogenOtherOwner", hydrogen_other_owner))
        filter_params.append(
            list_to_filter("productionSupportCurrency", production_support_currency)
        )
        filter_params.append(list_to_filter("ccusPrimaryOwner", ccus_primary_owner))
        filter_params.append(
            list_to_filter("hydrogenPrimaryOwner", hydrogen_primary_owner)
        )
        filter_params.append(
            list_to_filter("ccusPrimaryOwnerShare", ccus_primary_owner_share)
        )
        filter_params.append(
            list_to_filter("hydrogenPrimaryOwnerShare", hydrogen_primary_owner_share)
        )
        filter_params.append(
            list_to_filter(
                "productionSupportValueLocalPerKg",
                production_support_value_local_per_kg,
            )
        )
        filter_params.append(
            list_to_filter(
                "projectCO2CaptureCapacityPerYear",
                project_co2_capture_capacity_per_year,
            )
        )
        filter_params.append(list_to_filter("ccusProjectName", ccus_project_name))
        filter_params.append(
            list_to_filter("ccusProjectNameFull", ccus_project_name_full)
        )
        filter_params.append(
            list_to_filter("ccusProjectNameNative", ccus_project_name_native)
        )
        filter_params.append(list_to_filter("ccusProjectPhase", ccus_project_phase))
        filter_params.append(
            list_to_filter("hydrogenProjectPhase", hydrogen_project_phase)
        )
        filter_params.append(
            list_to_filter("ccusProjectSPVCompanyName", ccus_project_spv_company_name)
        )
        filter_params.append(
            list_to_filter(
                "hydrogenProjectSPVCompanyName", hydrogen_project_spv_company_name
            )
        )
        filter_params.append(list_to_filter("projectStatus", project_status))
        filter_params.append(list_to_filter("projectStatusMajor", project_status_major))
        filter_params.append(
            list_to_filter(
                "ccusProjectSupplyCapacityAC", ccus_project_supply_capacity_ac
            )
        )
        filter_params.append(list_to_filter("ccusRecordID", ccus_record_id))
        filter_params.append(list_to_filter("regionMajor", region_major))
        filter_params.append(list_to_filter("regionMinor", region_minor))
        filter_params.append(list_to_filter("geography", geography))
        filter_params.append(list_to_filter("stateProvince", state_province))
        filter_params.append(
            list_to_filter("technologiesPresent", technologies_present)
        )
        filter_params.append(list_to_filter("technology", technology))
        filter_params.append(list_to_filter("technologyMajor", technology_major))
        filter_params.append(list_to_filter("tenderName", tender_name))
        filter_params.append(list_to_filter("uom", uom))
        filter_params.append(list_to_filter("yearAnnounced", year_announced))
        filter_params.append(list_to_filter("yearOffline", year_offline))
        filter_params.append(list_to_filter("yearOnline", year_online))
        filter_params = [fp for fp in filter_params if fp != ""]
        if filter_exp is None:
            filter_exp = " AND ".join(filter_params)
        elif filter_params:
            filter_exp = " AND ".join(filter_params) + " AND (" + filter_exp + ")"
        params = {"page": page, "pageSize": page_size, "filter": filter_exp}
        return get_data(
            path="analytics/cet/projects/v1/blue-hydrogen",
            params=params,
            df_fn=self._convert_to_df,
            raw=raw,
            paginate=paginate,
        )

    @staticmethod
    def _convert_unique_values_to_df(resp: Response) -> DataFrame:
        return CetProjects._normalize(resp, "aggResultValue")

    @staticmethod
    def _convert_to_df(resp: Response) -> DataFrame:
        return CetProjects._normalize(resp, "results")

    @staticmethod
    def _normalize(resp: Response, key: str) -> DataFrame:
        df = pd.json_normalize(resp.json()[key])
        for column in [
            "ccusOandMContractEndDate",
            "ccusOandMContractStartDate",
            "createdTime",
            "dateAnnounced",
            "dateCompleted",
            "dateCompletedAfterFeasibility",
            "dateConstruction",
            "dateConstructionEstimated",
            "dateFinanced",
            "dateGeoProjectExplorationEnd",
            "dateGeoProjectExplorationStart",
            "dateOffline",
            "dateOnline",
            "datePermittingCompletion",
            "hydrogenOandMContractEndDate",
            "hydrogenOandMContractStartDate",
            "modifiedTime",
            "oandMContractEndDate",
            "oandMContractStartDate",
            "offtakeContractEndDate",
            "offtakeContractSignDate",
            "tenderDateAnnounced",
            "tenderDateClosed",
            "tenderDateOpened",
            "tenderProjectDateOnlineDeadline",
        ]:
            if column in df.columns:
                df[column] = pd.to_datetime(
                    df[column], utc=True, format="ISO8601", errors="coerce"
                )
        return df
