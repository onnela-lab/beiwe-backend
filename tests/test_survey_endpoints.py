from datetime import date
from unittest import mock

from constants.user_constants import ResearcherRole
from database.models import Survey
from tests.common import ResearcherSessionTest


#
## survey api
#


class TestCreateSurvey(ResearcherSessionTest):
    ENDPOINT_NAME = "survey_endpoints.create_survey"
    REDIRECT_ENDPOINT_NAME = "survey_endpoints.render_edit_survey"
    
    def test_tracking(self):
        self._test(Survey.TRACKING_SURVEY)
    
    def test_audio(self):
        self._test(Survey.AUDIO_SURVEY)
    
    def _test(self, survey_type: str):
        self.set_session_study_relation(ResearcherRole.researcher)
        self.assertEqual(Survey.objects.count(), 0)
        resp = self.smart_get_redirect(self.session_study.id, survey_type)
        self.assertEqual(resp.status_code, 302)
        self.assertEqual(Survey.objects.count(), 1)
        survey: Survey = Survey.obj_get()
        self.assertEqual(survey_type, survey.survey_type)


# FIXME: add schedule removal tests to this test
class TestDeleteSurvey(ResearcherSessionTest):
    ENDPOINT_NAME = "survey_endpoints.delete_survey"
    REDIRECT_ENDPOINT_NAME = "study_endpoints.view_study_page"
    
    def test(self):
        self.assertEqual(Survey.objects.count(), 0)
        self.set_session_study_relation(ResearcherRole.researcher)
        survey = self.generate_survey(self.session_study, Survey.TRACKING_SURVEY)
        self.assertEqual(Survey.objects.count(), 1)
        self.smart_post_redirect(self.session_study.id, survey.id)
        self.assertEqual(Survey.objects.count(), 1)
        self.assertEqual(Survey.objects.filter(deleted=False).count(), 0)


# FIXME: implement more details of survey object updates
class TestUpdateSurvey(ResearcherSessionTest):
    ENDPOINT_NAME = "survey_endpoints.update_survey"
    
    def test_with_hax_to_bypass_the_hard_bit(self):
        self.set_session_study_relation(ResearcherRole.researcher)
        survey = self.generate_survey(self.session_study, Survey.TRACKING_SURVEY)
        self.assertEqual(survey.settings, '{}')
        resp = self.smart_post(
            self.session_study.id,
            survey.id,
            content='[]',
            settings='[]',
            weekly_timings='[]',
            absolute_timings='[]',
            relative_timings='[]',
        )
        survey.refresh_from_db()
        self.assertEqual(survey.settings, '[]')
        self.assertEqual(resp.status_code, 201)

    def test_negative_number_of_random_questions_is_rejected_and_nothing_changes(self):
        self.set_session_study_relation(ResearcherRole.researcher)
        old_settings = '{"number_of_random_questions": 2}'
        survey = self.generate_survey(
            self.session_study, Survey.TRACKING_SURVEY, settings=old_settings
        )
        weekly = self.generate_weekly_schedule(survey, 1, 2, 3)
        absolute = self.generate_absolute_schedule(date(2020, 1, 15), survey, 15, 16)
        for bad_value in ("-1", "-100", "-0.5"):
            resp = self.smart_post(
                self.session_study.id,
                survey.id,
                content='[{"question_id": "abc"}]',
                settings=f'{{"number_of_random_questions": {bad_value}}}',
                weekly_timings='[[], [], [36000], [], [], [], []]',
                absolute_timings='[]',
                relative_timings='[]',
            )
            self.assertEqual(resp.status_code, 400)
            survey.refresh_from_db()
            self.assertEqual(survey.settings, old_settings)
            self.assertEqual(survey.content, '[]')
            self.assertEqual(list(survey.weekly_schedules.values_list("pk", flat=True)), [weekly.pk])
            self.assertEqual(
                list(survey.absolute_schedules.values_list("pk", flat=True)), [absolute.pk]
            )
    
    def test_zero_and_positive_number_of_random_questions_are_accepted(self):
        self._test_accepted_settings(
            '{"number_of_random_questions": 0}',
            '{"number_of_random_questions": 1}',
            '{"number_of_random_questions": 25}',
        )
    
    def test_settings_without_a_number_of_random_questions_are_accepted(self):
        self._test_accepted_settings(
            '{}',
            '{"number_of_random_questions": null}',
            '{"audio_survey_type": "compressed", "bit_rate": 64000}',
            'null',
        )
    
    def _test_accepted_settings(self, *settings_strings: str):
        self.set_session_study_relation(ResearcherRole.researcher)
        survey = self.generate_survey(self.session_study, Survey.TRACKING_SURVEY)
        for settings in settings_strings:
            resp = self.smart_post(
                self.session_study.id,
                survey.id,
                content='[]',
                settings=settings,
                weekly_timings='[]',
                absolute_timings='[]',
                relative_timings='[]',
            )
            self.assertEqual(resp.status_code, 201)
            survey.refresh_from_db()
            self.assertEqual(survey.settings, settings)


# FIXME: add interventions and survey schedules
class TestRenderEditSurvey(ResearcherSessionTest):
    ENDPOINT_NAME = "survey_endpoints.render_edit_survey"
    
    def test(self):
        self.set_session_study_relation(ResearcherRole.researcher)
        survey = self.generate_survey(self.session_study, Survey.TRACKING_SURVEY)
        self.smart_get_status_code(200, self.session_study.id, survey.id)
    
    def test_with_absolute_schedule_but_no_firebase_schedules(self):
        self._test_with_absolute_schedule()
    
    def test_absolute_schedules_with_firebase(self):
        with mock.patch("endpoints.survey_endpoints.AndroidFirebaseAppState") as m:
            m.check = p = mock.PropertyMock()
            p.return_value = True
            self._test_with_absolute_schedule()
            self.assertEqual(p.call_count, 1)  # it is only one because of short-circuiting.
    
    def _test_with_absolute_schedule(self):
        self.set_session_study_relation(ResearcherRole.researcher)
        survey = self.generate_survey(self.session_study, Survey.TRACKING_SURVEY, content=True)
        self.generate_absolute_schedule(date(2020, 1, 15), survey, 15, 16)
        self.smart_get_status_code(200, self.session_study.id, survey.id)
        
    def test_with_relative_schedule_but_no_firebase_schedules(self):
        self._test_with_relative_schedule()
        
    def test_relative_schedules_with_firebase(self):
        with mock.patch("endpoints.survey_endpoints.AndroidFirebaseAppState") as m:
            m.check = p = mock.PropertyMock()
            p.return_value = True
            self._test_with_relative_schedule()
            self.assertEqual(p.call_count, 1)  # it is only one because of short-circuiting.
    
    def _test_with_relative_schedule(self):
        self.set_session_study_relation(ResearcherRole.researcher)
        survey = self.generate_survey(self.session_study, Survey.TRACKING_SURVEY, content=True)
        self.generate_relative_schedule(survey, None, 1, 2, 3)
        self.smart_get_status_code(200, self.session_study.id, survey.id)
        
    def test_with_weekly_schedule_but_no_firebase_schedules(self):
        self._test_with_weekly_schedule()
        
    def test_weekly_schedules_with_firebase(self):
        with mock.patch("endpoints.survey_endpoints.AndroidFirebaseAppState") as m:
            m.check = p = mock.PropertyMock()
            p.return_value = True
            self._test_with_weekly_schedule()
            self.assertEqual(p.call_count, 1)  # it is only one because of short-circuiting.
    
    def _test_with_weekly_schedule(self):
        self.set_session_study_relation(ResearcherRole.researcher)
        survey = self.generate_survey(self.session_study, Survey.TRACKING_SURVEY, content=True)
        self.generate_weekly_schedule(survey, 1, 2, 3)  
        self.smart_get_status_code(200, self.session_study.id, survey.id)
