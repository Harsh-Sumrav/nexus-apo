import random

class MarketIntelligenceEngine:
    def __init__(self):
        # Sensitivity factors based on historical market volatility
        # Delhi (Azadpur Mandi) is highly volatile, hence higher multiplier
        self.market_sensitivity = {
            "Delhi": 1.25,    
            "Bengaluru": 1.05, 
            "Mumbai": 1.15
        }

    def get_market_pressure(self, crop, market_location):
        """
        Calculates supply-demand pressure.
        Integrates market sensitivity with simulated arrival quantity volatility.
        """
        # In a full-scale deployment, this would query the Agmarknet database
        # for daily modal prices and arrival quantities.
        base_arrival_volatility = random.uniform(0.4, 0.9)
        
        # Calculate Pressure Index
        pressure_index = base_arrival_volatility * self.market_sensitivity.get(market_location, 1.0)
        
        return round(min(1.0, pressure_index), 2)

# Instantiate the engine for the Producer to consume
optimizer = MarketIntelligenceEngine()