-- Lignes fictives pour l'essai d'intégration de la restitution (tests/integration/restitution.sh), écrites par
-- vigie_traitements comme le feraient les traitements. Aucune donnée réelle : pseudonymes tirés de md5('essai-…').
BEGIN;
INSERT INTO supervision.flux_etat (flux, etat, id_requete, demarre_le, battement_le, version_modele) VALUES
    ('score', 'actif', 'essai-score', now() - interval '10 minutes', now(), 'regle'),
    ('bronze_activites', 'arrete', 'essai-bronze', now() - interval '2 hours', now() - interval '1 hour', NULL);
INSERT INTO supervision.lots_flux (id_requete, id_lot, flux, debut_le, duree_ms, nb_lus, offsets_fin) VALUES
    ('essai-score', 0, 'score', now() - interval '40 seconds', 1200, 80, '{"activites.brutes|0": 80}'),
    ('essai-score', 1, 'score', now() - interval '20 seconds', 1500, 40, '{"activites.brutes|0": 120}'),
    ('essai-bronze', 0, 'bronze_activites', now() - interval '1 hour', 800, 400, '{"activites.brutes|0": 400}');
INSERT INTO supervision.verdicts_qualite (id_verdict, reglage, rendu_le, code, motifs, nb_lus, version_silver) VALUES
    ('essai-verdict-1', 'v1', now() - interval '1 day', 'non_conforme', '["quarantaine de activites : 3 %"]', 500, 2),
    ('essai-verdict-2', 'v1', now(), 'conforme', '[]', 1000, 3);
INSERT INTO supervision.bilans_lots (id_requete, id_lot, source, reglage, nb_lus, nb_valides, nb_quarantaine, nb_doublons,
                                     nb_effaces, nb_tardifs, offsets_fin, id_verdict) VALUES
    ('essai-silver', 0, 'activites', 'v1', 1000, 980, 15, 5, 0, 0, '{"activites.brutes|0": 1000}', 'essai-verdict-2'),
    ('essai-silver', 0, 'employes', 'v1', 20, 20, 0, 0, 0, 0, '{"cdc.public.employes|0": 20}', 'essai-verdict-2');
INSERT INTO supervision.controles_qualite (id_requete, id_lot, source, regle, criticite, nb_controles, nb_rejets) VALUES
    ('essai-silver', 0, 'activites', 'employe_connu', 'majeure', 1000, 12),
    ('essai-silver', 0, 'activites', 'horodatage_valide', 'bloquante', 1000, 3);
INSERT INTO supervision.ecritures_tables (couche, nom_table, version_delta, nb_lignes, ecrit_le) VALUES
    ('silver', 'activites', 3, 980, now() - interval '5 minutes'),
    ('gold', 'fait_alertes', 1, 3, now() - interval '4 minutes'),
    ('gold', 'cube_activite', 1, 3, now() - interval '3 minutes');

INSERT INTO public.alertes (id_alerte, jour, premier_signal_le, dernier_signal_le, employe_pseudo, departement, role_metier,
                            nb_signaux, score_max, gravite, rang_gravite, motif_principal, motifs_libelles, explication,
                            version_modele, statut) VALUES
    ('essai-a1', '2010-06-01', '2010-06-01 22:10', '2010-06-01 22:40', md5('essai-1'), 'Ventes', 'Commercial', 3, 0.97,
     'critique', 3, 'compte_parti', 'Compte utilisé après le départ', 'connexion après la date de départ', 'regle', 'nouvelle'),
    ('essai-a2', '2010-06-02', '2010-06-02 07:05', '2010-06-02 07:30', md5('essai-2'), 'Recherche', 'Ingénieur', 5, 0.91,
     'elevee', 2, 'usb_sans_habilitation', 'Clé USB branchée sans habilitation', 'clé USB presque jamais utilisée auparavant',
     'regle', 'en_examen'),
    ('essai-a3', '2010-06-03', '2010-06-03 23:00', '2010-06-03 23:00', md5('essai-3'), 'Ventes', 'Assistant', 1, 0.40,
     'faible', 0, 'poste_autrui_hors_horaires', 'Poste d''un collègue, hors horaires', NULL, 'regle', 'ecartee');
INSERT INTO public.alertes_semaine (semaine, gravite, motif_principal, nb_alertes) VALUES
    ('2010-05-31', 'critique', 'compte_parti', 1), ('2010-05-31', 'elevee', 'usb_sans_habilitation', 1),
    ('2010-05-31', 'faible', 'poste_autrui_hors_horaires', 1), ('2010-06-07', 'elevee', 'usb_sans_habilitation', 2);
INSERT INTO public.cube_activite (niveau_agregat, mois, departement, type_evenement, nb_employes, nb_employes_signales,
                                  nb_evenements, nb_hors_horaires, nb_signaux, masque) VALUES
    (5, NULL, 'Ventes', NULL, 40, 2, 5000, 300, 4, false),
    (5, NULL, 'Recherche', NULL, 25, 1, 3000, 150, 5, false),
    (5, NULL, 'Direction', NULL, NULL, NULL, NULL, NULL, NULL, true),
    (7, NULL, NULL, NULL, 68, 3, 8400, 460, 9, false);
INSERT INTO public.activite_heure (jour_semaine, jour_libelle, heure, type_evenement, nb_evenements, nb_signaux) VALUES
    (1, '1 lundi', 9, 'connexion', 120, 0), (1, '1 lundi', 23, 'connexion', 4, 2), (6, '6 samedi', 14, 'branchement_usb', 3, 1);
INSERT INTO public.indicateurs_jour (jour, nb_evenements, nb_employes_actifs, nb_hors_horaires, nb_branchements_usb, nb_copies,
                                     nb_connexions_autrui, nb_signaux, nb_alertes) VALUES
    ('2010-06-01', 2800, 60, 150, 12, 40, 3, 4, 1);
INSERT INTO public.detection_scenarios (version_modele, periode, scenario, scenario_libelle, nb_personnes, nb_detectees,
                                        delai_median_heures, en_service) VALUES
    ('regle', 'test', 1, '1 : fuite avant départ', 4, 3, 12.5, true),
    ('regle', 'test', 2, '2 : clé USB et recherche d''emploi', 3, 1, 30.0, true),
    ('regle', 'test', 3, '3 : administrateur mécontent', 2, 2, 2.0, true),
    ('regle', 'validation', 1, '1 : fuite avant départ', 5, 4, 10.0, true);
INSERT INTO public.courbe_charge (version_modele, periode, alertes_par_jour, part_personnes, precision_alertes, en_service) VALUES
    ('regle', 'test', 5, 0.40, 0.20, true), ('regle', 'test', 10, 0.60, 0.15, true), ('regle', 'test', 20, 0.80, 0.10, true);
INSERT INTO public.departs_alertes (semaines_avant_depart, nb_employes, nb_alertes, reference_pour_100) VALUES
    (0, 12, 3, 1.5), (1, 12, 2, 1.5), (2, 10, 1, 1.5);
INSERT INTO public.qualite_jour (traite_le, source, regle, criticite, nb_controles, nb_rejets) VALUES
    ('2026-12-20', 'activites', 'employe_connu', 'majeure', 1000, 12),
    ('2026-12-20', 'activites', 'horodatage_valide', 'bloquante', 1000, 3);
INSERT INTO public.publications (table_publiee, publiee_le, reglage, version_delta, nb_lignes) VALUES
    ('alertes', now() - interval '2 minutes', 'v1', 1, 3), ('cube_activite', now() - interval '2 minutes', 'v1', 1, 4);
COMMIT;
