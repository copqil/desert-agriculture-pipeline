# Study Region Selection

Six agricultural locations in Saudi Arabia were selected to represent different climatic and agricultural conditions. They follow the project proposal. The current deployment covers Qassim, Al-Jouf and Al-Ahsa, while Tabuk, Hail and Taif are reserved for future expansion.

The coordinates are sent to the NASA POWER and Open-Meteo APIs to retrieve the weather and soil data. They are approximate points in the named cities and not the positions of particular farms. This geographical diversity supports the comparison of rainfall, evapotranspiration, soil moisture and climatic water deficit across the locations.

| Region | Representative point | Latitude | Longitude | Collection |
|---|---|---|---|---|
| Qassim | Buraydah | 26.36 | 43.97 | Active |
| Al-Jouf | Sakaka | 29.97 | 40.21 | Active |
| Al-Ahsa | Hofuf | 25.38 | 49.59 | Active |
| Tabuk | Tabuk | 28.38 | 36.57 | Not yet |
| Hail | Hail | 27.52 | 41.69 | Not yet |
| Makkah highlands | Taif | 21.27 | 40.42 | Not yet |

The same values are in `regions.csv`, which the pipeline reads. To start collecting a region, change its `is_active` value from `false` to `true`.
