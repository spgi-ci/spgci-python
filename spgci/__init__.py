# Copyright 2026 S&P Global Energy (previously S&P Global Commodity Insights)

# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#       http://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""
S&P Global Commodity Insights API\n
More details available here: https://developer.platts.com

Getting Started
---------------
>>> import spgci as ci
>>> ci.set_credentials(``username``, ``password``)
>>> ci.MarketData().get_assessments_by_symbol(symbol="PCAAS00")
\n
"""

from .market_data import MarketData
from .forward_curves import ForwardCurves
from .ewindow_md import EWindowMarketData
from .wos import WorldOilSupply
from .wrd import WorldRefineryData
from .oil_demand import GlobalOilDemand
from .api_client import get_token
from .epf import EnergyPriceForecast
from .insights import Insights
from .na_gas import NANaturalGasAnalytics
from .crude_supply_risk import CrudeAnalytics
from .giem import GlobalIntegratedEnergyModel
from .lng_analytics import LNGGlobalAnalytics
from .arbflow import Arbflow
from .structured_heards import StructuredHeards
from .weather import Weather
from .chemicals import Chemicals
from .eu_gas_analytics import EUGasAnalytics
from .oil_ngl_analytics import OilNGLAnalytics
from .integrated_energy_scenarios import IntegratedEnergyScenarios
from .agriculture_and_food import AgriAndFood
from .americas_gas import AmericasGas
from .eu_power import EUPower
from .gas_long_term_supply_and_demand import GasLongTermSupplyAndDemand
from .scenario_manager import ScenarioManager
from .utilities import parallel
from .smart_heards import SmartHeards
from .rsm import Rsm
from .rcma import Rcma
from .chemicals_cost_margin import ChemicalsCostMargin
from .dckb import DataCenterKnowledgeBase
from .emissions_performance_analytics import EmissionsPerformanceAnalytics
from .cet_economic_outlooks import CetEconomicOutlooks
from .cet_market_outlooks import CetMarketOutlooks
from .cet_policies import CetPolicies
from .cet_ppa import CetPpa
from .cet_projects import CetProjects
from .cet_supply_chain import CetSupplyChain
from .global_eac_analytics import GlobalEacAnalytics
from .metals import Metals
from .roadfuel import RoadFuel
from .freight_rate_forecast import FreightRateForecast
from .power_evaluator import PowerEvaluator


from .config import username, password, set_credentials, version

__version__ = version


__all__ = [
    "MarketData",
    "username",
    "password",
    "set_credentials",
    "ForwardCurves",
    "EWindowMarketData",
    "WorldOilSupply",
    "WorldRefineryData",
    "get_token",
    "EnergyPriceForecast",
    "Insights",
    "LNGGlobalAnalytics",
    "GlobalOilDemand",
    "NANaturalGasAnalytics",
    "CrudeAnalytics",
    "Arbflow",
    "GlobalIntegratedEnergyModel",
    "StructuredHeards",
    "Weather",
    "Chemicals",
    "EUGasAnalytics",
    "OilNGLAnalytics",
    "IntegratedEnergyScenarios",
    "AgriAndFood",
    "AmericasGas",
    "EUPower",
    "GasLongTermSupplyAndDemand",
    "ScenarioManager",
    "SmartHeards",
    "parallel",
    "Rsm",
    "Rcma",
    "ChemicalsCostMargin",
    "DataCenterKnowledgeBase",
    "EmissionsPerformanceAnalytics",
    "CetEconomicOutlooks",
    "CetMarketOutlooks",
    "CetPolicies",
    "CetPpa",
    "CetProjects",
    "CetSupplyChain",
    "GlobalEacAnalytics",
    "Metals",
    "RoadFuel",
    "FreightRateForecast",
    "PowerEvaluator",
]
