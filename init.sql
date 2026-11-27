CREATE DATABASE IF NOT EXISTS golubchyk;
CREATE DATABASE IF NOT EXISTS olympic_dataset;

USE olympic_dataset;

CREATE TABLE IF NOT EXISTS athlete_event_results (
    edition VARCHAR(100),
    edition_id INT,
    country_noc VARCHAR(10),
    sport VARCHAR(100),
    event VARCHAR(150),
    result_id INT,
    athlete VARCHAR(150),
    athlete_id INT,
    pos VARCHAR(50),
    medal VARCHAR(20),
    isTeamSport VARCHAR(10)
);

INSERT INTO athlete_event_results (edition, edition_id, country_noc, sport, event, result_id, athlete, athlete_id, pos, medal, isTeamSport)
VALUES
    ('2020 Summer Olympics', 61, 'UKR', 'Athletics', 'High Jump', 1001, 'Athlete 1', 1, '3', 'Bronze', 'False'),
    ('2020 Summer Olympics', 61, 'UKR', 'Wrestling', 'Freestyle 86kg', 1002, 'Athlete 2', 2, '3', 'Bronze', 'False'),
    ('2020 Summer Olympics', 61, 'UKR', 'Swimming', '1500m Freestyle', 1003, 'Athlete 3', 3, '2', 'Silver', 'False'),
    ('2020 Summer Olympics', 61, 'UKR', 'Boxing', 'Middleweight', 1004, 'Athlete 4', 4, '2', 'Silver', 'False'),
    ('2020 Summer Olympics', 61, 'UKR', 'Canoeing', 'C-1 200m', 1005, 'Athlete 5', 5, '2', 'Silver', 'False'),
    ('2020 Summer Olympics', 61, 'UKR', 'Wrestling', 'Greco-Roman 87kg', 1006, 'Athlete 6', 6, '1', 'Gold', 'False');